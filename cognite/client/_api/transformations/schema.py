from __future__ import annotations

from typing import Any

from cognite.client._api_client import APIClient
from cognite.client.data_classes import (
    TransformationDestination,
    TransformationSchemaColumn,
    TransformationSchemaColumnList,
)
from cognite.client.data_classes.transformations.common import Edges, Instances, Nodes, SequenceRowsDestination
from cognite.client.utils._url import interpolate_and_url_encode


class TransformationSchemaAPI(APIClient):
    _RESOURCE_PATH = "/transformations/schema"

    async def retrieve(
        self, destination: TransformationDestination, conflict_mode: str | None = None
    ) -> TransformationSchemaColumnList:
        """`Get expected schema for a transformation destination <https://api-docs.cognite.com/20230101/tag/Schema/operation/getTransformationSchema>`_.

        Args:
            destination (TransformationDestination): destination for which the schema is requested.
            conflict_mode (str | None): conflict mode for which the schema is requested.

        Returns:
            TransformationSchemaColumnList: List of column descriptions

        Example:

            Get the schema for a transformation producing assets::

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes import TransformationDestination
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> columns = client.transformations.schema.retrieve(destination = TransformationDestination.assets())
        """

        schema_type, params = self._schema_type_and_params(destination)
        if conflict_mode:
            params["conflictMode"] = conflict_mode

        return await self._list(
            list_cls=TransformationSchemaColumnList,
            resource_cls=TransformationSchemaColumn,
            method="GET",
            resource_path=interpolate_and_url_encode(self._RESOURCE_PATH + "/{}", schema_type),
            filter=params or None,
        )

    @staticmethod
    def _schema_type_and_params(destination: TransformationDestination) -> tuple[str, dict[str, Any]]:
        match destination:
            case SequenceRowsDestination():
                return destination.type, {"externalId": destination.external_id}

            case Nodes() | Edges():
                params: dict[str, Any] = {
                    "instanceType": destination.type,
                    "withInstanceSpace": destination.instance_space is not None,
                }
                if destination.view is None:
                    params["isConnectionDefinition"] = True
                else:
                    params |= {
                        "viewSpace": destination.view.space,
                        "viewExternalId": destination.view.external_id,
                        "viewVersion": destination.view.version,
                    }
                return "instances", params

            case Instances():
                params = {"withInstanceSpace": destination.instance_space is not None}
                if (dm := destination.data_model) is not None:
                    params |= {
                        "dataModelSpace": dm.space,
                        "dataModelExternalId": dm.external_id,
                        "dataModelVersion": dm.version,
                        "type": dm.destination_type,
                    }
                    if dm.destination_relationship_from_type is not None:
                        params["relationshipFromType"] = dm.destination_relationship_from_type
                return "instances", params

            case _:
                return destination.type, {}
