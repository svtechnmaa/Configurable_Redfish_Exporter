"""Small offline contracts for the shared agent test workflow."""

from redfish_collector.main import app


def _registered_paths(routes) -> set[str]:
    """Flatten top-level routes and any nested `include_router` routers.

    Newer FastAPI/Starlette wraps an included router as an opaque
    `_IncludedRouter` object (no `.path`); its routes live under
    `.original_router.routes`.
    """
    paths: set[str] = set()
    for route in routes:
        path = getattr(route, "path", None)
        if path is not None:
            paths.add(path)
            continue
        nested_router = getattr(route, "original_router", None)
        if nested_router is not None:
            paths |= _registered_paths(nested_router.routes)
    return paths


def test_metrics_route_is_registered() -> None:
    routes = _registered_paths(app.routes)
    assert "/metrics" in routes


def test_application_metadata_is_stable() -> None:
    assert app.title == "Redfish Collector"

