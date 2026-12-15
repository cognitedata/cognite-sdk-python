from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from cognite.client._api_client import APIClient
    from cognite.client.utils._experimental import FeaturePreviewWarning


def data_domain_create_options(
    api: APIClient,
    warning: FeaturePreviewWarning,
    ensure_parent: bool,
    data_domain_external_id: str | None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Validates `data_domain_external_id` for a call that may create the parent database, and returns the extra
    body fields and the headers (alpha) to send with it. Both are empty when no data domain is given."""
    if data_domain_external_id is None:
        return {}, None
    if not ensure_parent:
        raise ValueError("data_domain_external_id is only allowed with ensure_parent=True")
    warning.warn()
    return {"dataDomainExternalId": data_domain_external_id}, api._alpha_version_header()
