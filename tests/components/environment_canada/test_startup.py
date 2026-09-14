"""Test startup and lifecycle behavior with unavailable Environment Canada APIs."""

import asyncio
from functools import partial
from typing import Any

import pytest

from homeassistant.components.environment_canada.coordinator import (
    ECDataUpdateCoordinator,
)
from homeassistant.config_entries import ConfigEntryState
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import CoreState, HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import UpdateFailed

from . import init_integration


@pytest.fixture
def hass_not_started(hass: HomeAssistant) -> None:
    """Exercise bootstrap instead of the default already-running HA fixture."""
    hass.set_state(CoreState.not_running)


@pytest.mark.usefixtures("hass_not_started", "entity_registry_enabled_by_default")
async def test_setup_without_network(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """All platforms load before any API call and recover after HA starts."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    assert entry.state is ConfigEntryState.LOADED
    runtime = entry.runtime_data
    runtime.weather_coordinator.ec_data.update.assert_not_awaited()
    runtime.aqhi_coordinator.ec_data.update.assert_not_awaited()
    runtime.radar_coordinator.ec_data.update.assert_not_awaited()
    assert hass.states.get("weather.home_forecast").state == STATE_UNAVAILABLE
    assert hass.states.get("camera.home_radar").state == STATE_UNAVAILABLE

    await hass.async_start()
    await hass.async_block_till_done(wait_background_tasks=True)

    runtime.weather_coordinator.ec_data.update.assert_awaited_once()
    runtime.aqhi_coordinator.ec_data.update.assert_awaited_once()
    runtime.radar_coordinator.ec_data.update.assert_awaited_once()
    assert hass.states.get("weather.home_forecast").state != STATE_UNAVAILABLE
    assert hass.states.get("camera.home_radar").state != STATE_UNAVAILABLE


@pytest.mark.usefixtures("hass_not_started", "entity_registry_enabled_by_default")
async def test_stalled_updates_do_not_block_start_or_unload(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """Startup completes with every API stalled; unload cancels their requests."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    pending = [hass.loop.create_future() for _ in range(3)]
    runtime = entry.runtime_data
    coordinators = (
        runtime.weather_coordinator,
        runtime.aqhi_coordinator,
        runtime.radar_coordinator,
    )

    async def stall(future: asyncio.Future[None]) -> None:
        await future

    for coordinator, future in zip(coordinators, pending, strict=True):
        coordinator.ec_data.update.side_effect = partial(stall, future)

    async with asyncio.timeout(5):
        await hass.async_start()
        await hass.async_block_till_done()
    assert hass.state is CoreState.running
    runtime.weather_coordinator.ec_data.update.assert_awaited_once()
    runtime.aqhi_coordinator.ec_data.update.assert_awaited_once()
    runtime.radar_coordinator.ec_data.update.assert_awaited_once()
    assert not any(future.done() for future in pending)

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert all(future.cancelled() for future in pending)


@pytest.mark.usefixtures("hass_not_started", "entity_registry_enabled_by_default")
async def test_unload_before_start(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """An entry removed before startup leaves no deferred API calls."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    runtime = entry.runtime_data
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_start()
    await hass.async_block_till_done(wait_background_tasks=True)
    runtime.weather_coordinator.ec_data.update.assert_not_awaited()
    runtime.aqhi_coordinator.ec_data.update.assert_not_awaited()
    runtime.radar_coordinator.ec_data.update.assert_not_awaited()


async def test_disabled_radar_does_not_fetch(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """The default disabled radar does not start background traffic."""
    entry = await init_integration(hass, ec_data)
    entry.runtime_data.radar_coordinator.ec_data.update.assert_not_awaited()


async def test_load_after_started(hass: HomeAssistant, ec_data: dict[str, Any]) -> None:
    """Enabling the integration after startup does not wait for another start event."""
    await hass.async_start()
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    await hass.async_block_till_done(wait_background_tasks=True)
    entry.runtime_data.weather_coordinator.ec_data.update.assert_awaited_once()
    entry.runtime_data.aqhi_coordinator.ec_data.update.assert_awaited_once()
    assert hass.states.get("weather.home_forecast").state != STATE_UNAVAILABLE


@pytest.mark.usefixtures("hass_not_started")
async def test_alerts_unavailable_before_initial_update(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """Missing initial data must not be reported as no active weather alerts."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    with pytest.raises(HomeAssistantError, match="not connected"):
        await hass.services.async_call(
            "environment_canada",
            "get_alerts",
            {"config_entry_id": entry.entry_id},
            blocking=True,
            return_response=True,
        )


@pytest.mark.usefixtures("hass_not_started")
async def test_sensor_metadata_after_initial_update(
    hass: HomeAssistant, ec_data: dict[str, Any]
) -> None:
    """Metadata populated after entity creation appears in sensor attributes."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    entry.runtime_data.weather_coordinator.ec_data.metadata.location = "Barrie"
    entry.runtime_data.weather_coordinator.ec_data.metadata.station = "ON/s0000415"
    await hass.async_start()
    await hass.async_block_till_done(wait_background_tasks=True)
    state = hass.states.get("sensor.home_temperature")
    assert state.attributes["location"] == "Barrie"
    assert state.attributes["station"] == "ON/s0000415"


@pytest.mark.parametrize(
    "coordinator_name",
    ["weather_coordinator", "aqhi_coordinator", "radar_coordinator"],
)
async def test_timeout_and_recovery(
    hass: HomeAssistant, ec_data: dict[str, Any], coordinator_name: str
) -> None:
    """Each coordinator bounds a stalled fetch and recovers on its next update."""
    entry = await init_integration(hass, ec_data)
    coordinator: ECDataUpdateCoordinator = getattr(entry.runtime_data, coordinator_name)
    update_timeout = coordinator.update_timeout
    coordinator.update_timeout = 0
    pending = hass.loop.create_future()

    async def stall() -> None:
        await pending

    coordinator.ec_data.update.side_effect = stall
    await coordinator.async_refresh()
    assert not coordinator.last_update_success
    assert isinstance(coordinator.last_exception, TimeoutError)
    assert pending.cancelled()

    coordinator.ec_data.update.side_effect = None
    coordinator.update_timeout = update_timeout
    await coordinator.async_refresh()
    assert coordinator.last_update_success


@pytest.mark.parametrize("state", [CoreState.not_running, CoreState.starting])
@pytest.mark.usefixtures("hass_not_started")
async def test_refresh_before_started(
    hass: HomeAssistant, ec_data: dict[str, Any], state: CoreState
) -> None:
    """Manual and periodic refreshes cannot make network calls during startup."""
    entry = await init_integration(hass, ec_data, wait_background_tasks=False)
    coordinator = entry.runtime_data.weather_coordinator
    hass.set_state(state)
    with pytest.raises(UpdateFailed, match="Waiting for Home Assistant"):
        await coordinator._async_update_data()
    coordinator.ec_data.update.assert_not_awaited()
