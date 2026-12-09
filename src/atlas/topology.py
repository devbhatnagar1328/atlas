"""Static simulator service topology and graph validation helpers."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable

from atlas.domain import Service, ServiceDependency


SERVICES = (
    Service(service_id="checkout", display_name="Checkout", criticality="critical", owner_team="commerce"),
    Service(service_id="inventory", display_name="Inventory", criticality="high", owner_team="commerce"),
    Service(service_id="payments", display_name="Payments", criticality="critical", owner_team="commerce"),
    Service(service_id="authentication", display_name="Authentication", criticality="critical", owner_team="identity"),
    Service(service_id="users", display_name="Users", criticality="high", owner_team="identity"),
    Service(service_id="database", display_name="Database", criticality="critical", owner_team="platform"),
    Service(service_id="notifications", display_name="Notifications", criticality="low", owner_team="messaging"),
)

# ``service_id`` depends on ``depends_on_service_id``.
DEPENDENCIES = (
    ServiceDependency(service_id="checkout", depends_on_service_id="inventory"),
    ServiceDependency(service_id="checkout", depends_on_service_id="payments"),
    ServiceDependency(service_id="checkout", depends_on_service_id="authentication"),
    ServiceDependency(service_id="checkout", depends_on_service_id="users"),
    ServiceDependency(service_id="checkout", depends_on_service_id="database"),
    ServiceDependency(service_id="checkout", depends_on_service_id="notifications", dependency_type="asynchronous"),
    ServiceDependency(service_id="inventory", depends_on_service_id="database"),
    ServiceDependency(service_id="payments", depends_on_service_id="database"),
    ServiceDependency(service_id="authentication", depends_on_service_id="users"),
    ServiceDependency(service_id="users", depends_on_service_id="database"),
    ServiceDependency(service_id="notifications", depends_on_service_id="database", dependency_type="asynchronous"),
)


def validate_dependency_graph(
    services: Iterable[Service], dependencies: Iterable[ServiceDependency]
) -> None:
    """Raise ``ValueError`` for unknown services, duplicate edges, or cycles."""

    service_ids = {service.service_id for service in services}
    if not service_ids:
        raise ValueError("service graph must contain at least one service")

    edges: set[tuple[str, str]] = set()
    # Graph traversal follows caller -> dependency. A cycle is invalid regardless
    # of traversal direction, and this direction matches the stored edge meaning.
    adjacency: dict[str, list[str]] = defaultdict(list)
    indegree = dict.fromkeys(service_ids, 0)
    for edge in dependencies:
        if edge.service_id not in service_ids or edge.depends_on_service_id not in service_ids:
            raise ValueError(f"dependency references unknown service: {edge}")
        key = (edge.service_id, edge.depends_on_service_id)
        if key in edges:
            raise ValueError(f"duplicate dependency edge: {key}")
        edges.add(key)
        adjacency[edge.service_id].append(edge.depends_on_service_id)
        indegree[edge.depends_on_service_id] += 1

    queue = deque(node for node, degree in indegree.items() if degree == 0)
    visited = 0
    while queue:
        node = queue.popleft()
        visited += 1
        for dependency in adjacency[node]:
            indegree[dependency] -= 1
            if indegree[dependency] == 0:
                queue.append(dependency)
    if visited != len(service_ids):
        raise ValueError("dependency graph contains a cycle")


def downstream_services(
    service_id: str,
    services: Iterable[Service],
    dependencies: Iterable[ServiceDependency],
) -> tuple[str, ...]:
    """Return all transitive callers that depend on ``service_id``."""

    service_ids = {service.service_id for service in services}
    if service_id not in service_ids:
        raise ValueError(f"unknown service: {service_id}")
    reverse: dict[str, list[str]] = defaultdict(list)
    for edge in dependencies:
        reverse[edge.depends_on_service_id].append(edge.service_id)

    discovered: set[str] = set()
    queue = deque(reverse[service_id])
    while queue:
        caller = queue.popleft()
        if caller in discovered or caller == service_id:
            continue
        discovered.add(caller)
        queue.extend(reverse[caller])
    return tuple(sorted(discovered))
