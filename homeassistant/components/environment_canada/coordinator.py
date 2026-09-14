"""Coordinator for the Environment Canada (EC) component."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
import logging
from typing import Any, override
import xml.etree.ElementTree as ET

from env_canada import ECAirQuality, ECMap, ECWeather, ECWeatherUpdateFailed, ec_exc

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CoreState, HomeAssistant, callback
from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.start import async_at_started
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)

WEATHER_UPDATE_TIMEOUT = 30
RADAR_UPDATE_TIMEOUT = 90

type ECConfigEntry = ConfigEntry[ECRuntimeData]
type ECDataType = ECAirQuality | ECMap | ECWeather


@dataclass
class ECRuntimeData:
    """Class to hold EC runtime data."""

    aqhi_coordinator: ECDataUpdateCoordinator[ECAirQuality]
    radar_coordinator: ECDataUpdateCoordinator[ECMap]
    weather_coordinator: ECDataUpdateCoordinator[ECWeather]


class ECDataUpdateCoordinator[DataT: ECDataType](DataUpdateCoordinator[DataT]):
    """Class to manage fetching EC data."""

    config_entry: ECConfigEntry

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ECConfigEntry,
        ec_data: DataT,
        name: str,
        update_interval: timedelta,
    ) -> None:
        """Initialize global EC data updater."""
        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name=f"{DOMAIN} {name}",
            update_interval=update_interval,
        )
        self.ec_data = ec_data
        self.last_update_success = False
        self._initial_refresh_task: asyncio.Task[None] | None = None
        self._unsub_started: Callable[[], None] | None = None
        self.update_timeout: float = (
            RADAR_UPDATE_TIMEOUT
            if isinstance(ec_data, ECMap)
            else WEATHER_UPDATE_TIMEOUT
        )
        entry.async_on_unload(self._async_cancel_initial_refresh)
        self.device_info = DeviceInfo(
            entry_type=DeviceEntryType.SERVICE,
            identifiers={(DOMAIN, entry.entry_id)},
            manufacturer="Environment Canada",
            configuration_url="https://weather.gc.ca/",
        )

    @callback
    @override
    def async_add_listener(
        self, update_callback: Callable[[], None], context: Any = None
    ) -> Callable[[], None]:
        """Fetch for enabled entities without making setup wait for the network."""
        first_listener = not self._listeners
        remove_listener = super().async_add_listener(update_callback, context)
        if first_listener and not self.last_update_success:
            self._unsub_started = async_at_started(self.hass, self._async_start_refresh)

        @callback
        def remove() -> None:
            remove_listener()
            if not self._listeners:
                self._async_cancel_initial_refresh()

        return remove

    @callback
    def _async_start_refresh(self, hass: HomeAssistant) -> None:
        """Start a lifecycle-owned task only after Core reaches running."""
        self._unsub_started = None
        if not self._listeners or self._shutdown_requested or hass.is_stopping:
            return
        if self._initial_refresh_task and not self._initial_refresh_task.done():
            return
        # Keep the initial I/O in this background task, outside the debouncer.
        self._initial_refresh_task = self.config_entry.async_create_background_task(
            hass,
            self.async_refresh(),
            name=f"{self.name} initial refresh",
            eager_start=False,
        )

    @callback
    def _async_cancel_initial_refresh(self) -> None:
        """Cancel deferred or running initial work on unload/entity removal."""
        if self._unsub_started:
            self._unsub_started()
            self._unsub_started = None
        if self._initial_refresh_task and not self._initial_refresh_task.done():
            self._initial_refresh_task.cancel()
        self._initial_refresh_task = None

    @override
    async def _async_update_data(self) -> DataT:
        """Fetch data from EC."""
        # Also guard periodic/manual refreshes during an unusually long HA startup.
        if self.hass.state is not CoreState.running:
            raise UpdateFailed("Waiting for Home Assistant to finish starting")
        try:
            async with asyncio.timeout(self.update_timeout):
                await self.ec_data.update()
        except (ET.ParseError, ECWeatherUpdateFailed, ec_exc.UnknownStationId) as ex:
            raise UpdateFailed(f"Error fetching {self.name} data: {ex}") from ex
        return self.ec_data
