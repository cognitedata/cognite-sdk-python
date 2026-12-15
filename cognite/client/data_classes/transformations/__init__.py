from __future__ import annotations

import warnings
from abc import abstractmethod
from copy import deepcopy
from typing import TYPE_CHECKING, Any, Literal, cast

from cognite.client.data_classes._base import (
    CogniteFilter,
    CogniteListUpdate,
    CognitePrimitiveUpdate,
    CogniteResource,
    CogniteResourceList,
    CogniteUpdate,
    ExternalIDTransformerMixin,
    IdTransformerMixin,
    PropertySpec,
    WriteableCogniteResource,
    WriteableCogniteResourceList,
    WriteableCogniteResourceWithClientRef,
)
from cognite.client.data_classes.shared import TimestampRange
from cognite.client.data_classes.transformations.common import (
    NonceCredentials,
    OidcCredentials,
    TransformationBlockedInfo,
    TransformationDestination,
)
from cognite.client.data_classes.transformations.externaldata import (  # noqa: F401
    ExternalDataSource,
    ExternalDataSourceList,
    ExternalDataSourceRotatedKeys,
    ExternalDataSourceRotatedKeysList,
    ExternalDataSourceRotateKeys,
    ExternalDataSourceUsability,
    ExternalDataSourceWrite,
    ExternalDataSourceWriteList,
    OneLakeCredentials,
    OneLakeCredentialsWrite,
    OneLakeExternalDataSource,
    OneLakeExternalDataSourceWrite,
    OneLakeLocationDescription,
    OneLakeSettings,
    OneLakeSettingsWrite,
    SnowflakeCredentials,
    SnowflakeCredentialsWrite,
    SnowflakeExternalDataSource,
    SnowflakeExternalDataSourceWrite,
    SnowflakeLocationDescription,
    SnowflakeSettings,
    SnowflakeSettingsWrite,
)
from cognite.client.data_classes.transformations.jobs import TransformationJob, TransformationJobList
from cognite.client.data_classes.transformations.schedules import TransformationSchedule
from cognite.client.data_classes.transformations.schema import TransformationSchemaColumnList
from cognite.client.exceptions import CogniteAPIError, PyodideJsException
from cognite.client.utils._async_helpers import run_sync
from cognite.client.utils._text import convert_all_keys_to_camel_case, copy_doc_from_async

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient


def _warn_if_oidc_credentials_set(
    source_oidc_credentials: OidcCredentials | None,
    destination_oidc_credentials: OidcCredentials | None,
) -> None:
    deprecated = [
        name
        for name, value in (
            ("source_oidc_credentials", source_oidc_credentials),
            ("destination_oidc_credentials", destination_oidc_credentials),
        )
        if value is not None
    ]
    if deprecated:
        replacement = ", ".join(name.replace("oidc_credentials", "nonce") for name in deprecated)
        # Todo: Remove this warning in the next major version of the SDK.
        warnings.warn(
            f"Setting {', '.join(deprecated)} is deprecated. Use {replacement} instead. "
            f"This will be removed in the next major version of the SDK.",
            DeprecationWarning,
            stacklevel=3,
        )


class SessionDetails:
    """Details of a source session.

    Args:
        session_id (int | None): CDF source session ID
        client_id (str | None): Idp source client ID
        project_name (str | None): CDF source project name
    """

    def __init__(
        self,
        session_id: int | None = None,
        client_id: str | None = None,
        project_name: str | None = None,
    ) -> None:
        self.session_id = session_id
        self.client_id = client_id
        self.project_name = project_name

    @classmethod
    def load(cls, resource: dict[str, Any]) -> SessionDetails:
        return cls(
            session_id=resource.get("sessionId"),
            client_id=resource.get("clientId"),
            project_name=resource.get("projectName"),
        )

    @classmethod
    def _load_if(cls, data: dict[str, Any] | None) -> SessionDetails | None:
        return cls.load(data) if data is not None else None

    load_if = _load_if  # SessionDetails has no private load method, so these are the same

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        """Dump the instance into a json serializable Python data type.

        Args:
            camel_case (bool): Use camelCase for attribute names. Defaults to True.

        Returns:
            dict[str, Any]: A dictionary representation of the instance.
        """
        ret = vars(self)

        if camel_case:
            return convert_all_keys_to_camel_case(ret)
        return ret


class _TransformationsCredentialsMixin:
    source_nonce: NonceCredentials | None
    source_oidc_credentials: OidcCredentials | None
    destination_nonce: NonceCredentials | None
    destination_oidc_credentials: OidcCredentials | None

    async def _process_credentials(
        self,
        cognite_client: AsyncCogniteClient,
        sessions_cache: dict[str, NonceCredentials] | None = None,
        keep_none: bool = False,
    ) -> None:
        if sessions_cache is None:
            sessions_cache = {}

        if self.source_nonce is None and self.source_oidc_credentials:
            self.source_nonce = await self._try_get_or_create_nonce(
                self.source_oidc_credentials,
                sessions_cache,
                keep_none,
                credentials_name="source",
                cognite_client=cognite_client,
            )
            if self.source_nonce:
                self.source_oidc_credentials = None

        if self.destination_nonce is None and self.destination_oidc_credentials:
            self.destination_nonce = await self._try_get_or_create_nonce(
                self.destination_oidc_credentials,
                sessions_cache,
                keep_none,
                credentials_name="destination",
                cognite_client=cognite_client,
            )
            if self.destination_nonce:
                self.destination_oidc_credentials = None

    @staticmethod
    async def _try_get_or_create_nonce(
        oidc_credentials: OidcCredentials,
        sessions_cache: dict[str, NonceCredentials],
        keep_none: bool,
        credentials_name: Literal["source", "destination"],
        cognite_client: AsyncCogniteClient,
    ) -> NonceCredentials | None:
        if keep_none and oidc_credentials is None:
            return None

        project = oidc_credentials.cdf_project_name or cognite_client.config.project

        key = "DEFAULT"
        if oidc_credentials:
            key = f"{oidc_credentials.client_id}:{hash(oidc_credentials.client_secret)}:{project}"

        if (ret := sessions_cache.get(key)) is None:
            credentials = None
            if oidc_credentials and oidc_credentials.client_id and oidc_credentials.client_secret:
                credentials = oidc_credentials.as_client_credentials()

            # We want to create a session using the supplied 'oidc_credentials' (either 'source_oidc_credentials'
            # or 'destination_oidc_credentials') and send the nonce to the Transformations backend, to avoid sending
            # (and it having to store) the full set of client credentials. However, there is no easy way to do this
            # without instantiating a new 'AsyncCogniteClient' with the given credentials:
            from cognite.client import AsyncCogniteClient

            config = deepcopy(cognite_client.config)
            config.project = project
            config.credentials = oidc_credentials.as_credential_provider()
            other_client = AsyncCogniteClient(config)
            try:
                session = await other_client.iam.sessions.create(credentials)
                ret = sessions_cache[key] = NonceCredentials(session.id, session.nonce, project)
            except CogniteAPIError as err:
                # This is fine, we might be missing SessionsACL. The OIDC credentials will then be passed
                # directly to the backend service. We do however not catch CogniteAuthError as that would
                # mean the credentials are invalid.
                msg = (
                    f"Unable to create a session and get a nonce towards {project=} using the provided "
                    f"{credentials_name} credentials: {err!r}"
                    "\nProvided OIDC credentials will be passed on to the transformation service."
                )
                warnings.warn(msg, UserWarning)
            except PyodideJsException:
                # CORS policy blocks call to get token with the provided credentials (url not Fusion,
                # but e.g. Microsoft), so we must pass the credentials on to the backend
                pass
        return ret


class Transformation(WriteableCogniteResourceWithClientRef["TransformationWrite"], _TransformationsCredentialsMixin):
    """The transformation resource allows transforming data in CDF.

    Args:
        id (int): A server-generated ID for the object.
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        name (str): The name of the Transformation.
        query (str): SQL query of the transformation.
        destination (TransformationDestination): see TransformationDestination for options.
        conflict_mode (Literal['abort', 'delete', 'update', 'upsert']): What to do in case of id collisions: either "abort", "upsert", "update" or "delete"
        is_public (bool): Indicates if the transformation is visible to all in project or only to the owner.
        ignore_null_fields (bool): Indicates how null values are handled on updates: ignore or set null.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        owner (str): Owner of the transformation: requester's identity.
        owner_is_current_user (bool): Indicates if the transformation belongs to the current user.
        source_oidc_credentials (OidcCredentials | None): Configure the transformation to authenticate with the given oidc credentials key on the destination.
        destination_oidc_credentials (OidcCredentials | None): Configure the transformation to authenticate with the given oidc credentials on the destination.
        running_job (TransformationJob | None): Details for the job of this transformation currently running.
        last_finished_job (TransformationJob | None): Details for the last finished job of this transformation.
        blocked (TransformationBlockedInfo | None): Provides reason and time if the transformation is blocked.
        schedule (TransformationSchedule | None): Details for the schedule if the transformation is scheduled.
        data_set_id (int | None): No description.
        source_nonce (NonceCredentials | None): Single use credentials to bind to a CDF session for reading.
        destination_nonce (NonceCredentials | None): Single use credentials to bind to a CDF session for writing.
        source_session (SessionDetails | None): Details for the session used to read from the source project.
        destination_session (SessionDetails | None): Details for the session used to write to the destination project.
        tags (list[str] | None): No description.
        data_domain_external_id (str | None): The external ID of the data domain this transformation belongs to.
    """

    def __init__(
        self,
        id: int,
        external_id: str,
        name: str,
        query: str,
        destination: TransformationDestination,
        conflict_mode: Literal["abort", "delete", "update", "upsert"],
        is_public: bool,
        ignore_null_fields: bool,
        created_time: int,
        last_updated_time: int,
        owner: str,
        owner_is_current_user: bool,
        source_oidc_credentials: OidcCredentials | None = None,
        destination_oidc_credentials: OidcCredentials | None = None,
        running_job: TransformationJob | None = None,
        last_finished_job: TransformationJob | None = None,
        blocked: TransformationBlockedInfo | None = None,
        schedule: TransformationSchedule | None = None,
        data_set_id: int | None = None,
        source_nonce: NonceCredentials | None = None,
        destination_nonce: NonceCredentials | None = None,
        source_session: SessionDetails | None = None,
        destination_session: SessionDetails | None = None,
        tags: list[str] | None = None,
        data_domain_external_id: str | None = None,
    ) -> None:
        _warn_if_oidc_credentials_set(source_oidc_credentials, destination_oidc_credentials)
        self.external_id = external_id
        self.name = name
        self.ignore_null_fields = ignore_null_fields
        self.source_oidc_credentials = source_oidc_credentials
        self.destination_oidc_credentials = destination_oidc_credentials
        self.source_nonce = source_nonce
        self.destination_nonce = destination_nonce
        self.data_set_id = data_set_id
        self.data_domain_external_id = data_domain_external_id
        self.id = id
        self.query = query
        self.destination = destination
        self.conflict_mode = conflict_mode
        self.is_public = is_public
        self.created_time = created_time
        self.last_updated_time = last_updated_time
        self.owner = owner
        self.owner_is_current_user = owner_is_current_user
        self.running_job = running_job
        self.last_finished_job = last_finished_job
        self.blocked = blocked
        self.schedule = schedule
        self.source_session = source_session
        self.destination_session = destination_session
        self.tags = tags or []

        if self.schedule:
            self.schedule.id = self.schedule.id or self.id
            self.schedule.external_id = self.schedule.external_id or self.external_id
        if self.running_job:
            self.running_job.id = self.running_job.id or self.id
        if self.last_finished_job:
            self.last_finished_job.id = self.last_finished_job.id or self.id
        if self.schedule and self.external_id != self.schedule.external_id:
            raise ValueError("Transformation external_id must be the same as the schedule.external_id.")
        if (
            (self.schedule and self.id != self.schedule.id)
            or (self.running_job and self.id != self.running_job.transformation_id)
            or (self.last_finished_job and self.id != self.last_finished_job.transformation_id)
        ):
            raise ValueError("Transformation id must be the same as the schedule, running_job, last_running_job id.")

    def as_write(self) -> TransformationWrite:
        """Returns a writeable version of this transformation."""
        return TransformationWrite(
            external_id=self.external_id,
            name=self.name,
            ignore_null_fields=self.ignore_null_fields,
            query=self.query,
            destination=self.destination,
            conflict_mode=self.conflict_mode,
            is_public=self.is_public,
            source_oidc_credentials=self.source_oidc_credentials,
            destination_oidc_credentials=self.destination_oidc_credentials,
            data_set_id=self.data_set_id,
            source_nonce=self.source_nonce,
            destination_nonce=self.destination_nonce,
            tags=self.tags,
            # The default data domain can't be sent explicitly, so it is unset: leaving it out means "UNGOVERNED"
            data_domain_external_id=None
            if self.data_domain_external_id == "UNGOVERNED"
            else self.data_domain_external_id,
        )

    @property
    def has_source_oidc_credentials(self) -> bool:
        return self.source_oidc_credentials is not None

    @property
    def has_destination_oidc_credentials(self) -> bool:
        return self.destination_oidc_credentials is not None

    def copy(self) -> Transformation:
        return Transformation(
            id=self.id,
            external_id=self.external_id,
            name=self.name,
            query=self.query,
            destination=self.destination,
            conflict_mode=self.conflict_mode,
            is_public=self.is_public,
            ignore_null_fields=self.ignore_null_fields,
            source_oidc_credentials=self.source_oidc_credentials,
            destination_oidc_credentials=self.destination_oidc_credentials,
            created_time=self.created_time,
            last_updated_time=self.last_updated_time,
            owner=self.owner,
            owner_is_current_user=self.owner_is_current_user,
            running_job=self.running_job,
            last_finished_job=self.last_finished_job,
            blocked=self.blocked,
            schedule=self.schedule,
            data_set_id=self.data_set_id,
            data_domain_external_id=self.data_domain_external_id,
            source_nonce=self.source_nonce,
            destination_nonce=self.destination_nonce,
            source_session=self.source_session,
            destination_session=self.destination_session,
            tags=self.tags,
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        """Dump the instance into a json serializable Python data type.

        Args:
            camel_case (bool): Use camelCase for attribute names. Defaults to True.

        Returns:
            dict[str, Any]: A dictionary representation of the instance.
        """
        ret = super().dump(camel_case=camel_case)

        for name, prop in ret.items():
            if hasattr(prop, "dump"):
                ret[name] = prop.dump(camel_case=camel_case)
        return ret

    async def run_async(self, wait: bool = True, timeout: float | None = None) -> TransformationJob:
        """Run this transformation.
        Args:
            wait (bool): Whether to wait for the transformation to finish. Defaults to True.
            timeout (float | None): How long to wait for the transformation to finish, in seconds. If None, wait indefinitely. Only used if `wait` is True. Defaults to None.
        Returns:
            TransformationJob: The started transformation job.
        """
        return await self._cognite_client.transformations.run(transformation_id=self.id, wait=wait, timeout=timeout)

    @copy_doc_from_async(run_async)
    def run(self, wait: bool = True, timeout: float | None = None) -> TransformationJob:
        return run_sync(self.run_async(wait=wait, timeout=timeout))

    async def cancel_async(self) -> None:
        """Cancel this transformation."""
        if self.id is None:
            await self._cognite_client.transformations.cancel(transformation_external_id=self.external_id)
        else:
            await self._cognite_client.transformations.cancel(transformation_id=self.id)

    @copy_doc_from_async(cancel_async)
    def cancel(self) -> None:
        return run_sync(self.cancel_async())

    async def jobs_async(self) -> TransformationJobList:
        """List all jobs for this transformation."""
        return await self._cognite_client.transformations.jobs.list(transformation_id=self.id)

    @copy_doc_from_async(jobs_async)
    def jobs(self) -> TransformationJobList:
        return run_sync(self.jobs_async())

    @classmethod
    def _load(cls, resource: dict) -> Transformation:
        return cls(
            id=resource["id"],
            external_id=resource["externalId"],
            name=resource["name"],
            query=resource["query"],
            destination=TransformationDestination._load(resource["destination"]),
            conflict_mode=resource["conflictMode"],
            is_public=resource["isPublic"],
            ignore_null_fields=resource["ignoreNullFields"],
            source_oidc_credentials=OidcCredentials._load_if(resource.get("sourceOidcCredentials")),
            destination_oidc_credentials=OidcCredentials._load_if(resource.get("destinationOidcCredentials")),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            owner=resource["owner"],
            owner_is_current_user=resource["ownerIsCurrentUser"],
            running_job=TransformationJob._load_if(resource.get("runningJob")),
            last_finished_job=TransformationJob._load_if(resource.get("lastFinishedJob")),
            blocked=TransformationBlockedInfo._load_if(resource.get("blocked")),
            schedule=TransformationSchedule._load_if(resource.get("schedule")),
            data_set_id=resource.get("dataSetId"),
            data_domain_external_id=resource.get("dataDomainExternalId"),
            source_nonce=NonceCredentials._load_if(resource.get("sourceNonce")),
            destination_nonce=NonceCredentials._load_if(resource.get("destinationNonce")),
            source_session=SessionDetails._load_if(resource.get("sourceSession")),
            destination_session=SessionDetails._load_if(resource.get("destinationSession")),
            tags=resource.get("tags"),
        )

    def __hash__(self) -> int:
        return hash(self.external_id)


class TransformationWrite(WriteableCogniteResource["TransformationWrite"], _TransformationsCredentialsMixin):
    """The transformation resource allows transforming data in CDF.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        name (str): The name of the Transformation.
        ignore_null_fields (bool): Indicates how null values are handled on updates: ignore or set null.
        query (str | None): SQL query of the transformation.
        destination (TransformationDestination | None): see TransformationDestination for options.
        conflict_mode (Literal['abort', 'delete', 'update', 'upsert'] | None): What to do in case of id collisions: either "abort", "upsert", "update" or "delete"
        is_public (bool): Indicates if the transformation is visible to all in project or only to the owner.
        source_oidc_credentials (OidcCredentials | None): Configure the transformation to authenticate with the given oidc credentials key on the destination.
        destination_oidc_credentials (OidcCredentials | None): Configure the transformation to authenticate with the given oidc credentials on the destination.
        data_set_id (int | None): No description.
        source_nonce (NonceCredentials | None): Single use credentials to bind to a CDF session for reading.
        destination_nonce (NonceCredentials | None): Single use credentials to bind to a CDF session for writing.
        tags (list[str] | None): No description.
        data_domain_external_id (str | None): The external ID of the data domain this transformation belongs to. Leave out (None) for the "UNGOVERNED" data domain. `Transformation.as_write()` leaves it out for a transformation in that data domain.
    """

    def __init__(
        self,
        external_id: str,
        name: str,
        ignore_null_fields: bool = False,
        query: str | None = None,
        destination: TransformationDestination | None = None,
        conflict_mode: Literal["abort", "delete", "update", "upsert"] | None = None,
        is_public: bool = True,
        source_oidc_credentials: OidcCredentials | None = None,
        destination_oidc_credentials: OidcCredentials | None = None,
        data_set_id: int | None = None,
        source_nonce: NonceCredentials | None = None,
        destination_nonce: NonceCredentials | None = None,
        tags: list[str] | None = None,
        data_domain_external_id: str | None = None,
    ) -> None:
        _warn_if_oidc_credentials_set(source_oidc_credentials, destination_oidc_credentials)
        self.external_id = external_id
        self.name = name
        self.ignore_null_fields = ignore_null_fields
        self.source_oidc_credentials = source_oidc_credentials
        self.destination_oidc_credentials = destination_oidc_credentials
        self.source_nonce = source_nonce
        self.destination_nonce = destination_nonce
        self.data_set_id = data_set_id
        self.data_domain_external_id = data_domain_external_id
        self.query = query
        self.destination = destination
        self.conflict_mode = conflict_mode
        self.is_public = is_public
        self.tags = tags

    @classmethod
    def _load(cls, resource: dict) -> TransformationWrite:
        return cls(
            external_id=resource["externalId"],
            name=resource["name"],
            ignore_null_fields=resource["ignoreNullFields"],
            query=resource.get("query"),
            destination=TransformationDestination._load_if(resource.get("destination")),
            conflict_mode=resource.get("conflictMode"),
            is_public=resource.get("isPublic", True),
            source_oidc_credentials=OidcCredentials._load_if(resource.get("sourceOidcCredentials")),
            destination_oidc_credentials=OidcCredentials._load_if(resource.get("destinationOidcCredentials")),
            data_set_id=resource.get("dataSetId"),
            data_domain_external_id=resource.get("dataDomainExternalId"),
            source_nonce=NonceCredentials._load_if(resource.get("sourceNonce")),
            destination_nonce=NonceCredentials._load_if(resource.get("destinationNonce")),
            tags=resource.get("tags"),
        )

    def copy(self) -> TransformationWrite:
        return TransformationWrite(
            self.external_id,
            self.name,
            self.ignore_null_fields,
            self.query,
            self.destination,
            cast(Literal["abort", "delete", "update", "upsert"], self.conflict_mode),
            self.is_public,
            self.source_oidc_credentials,
            self.destination_oidc_credentials,
            self.data_set_id,
            self.source_nonce,
            self.destination_nonce,
            self.tags,
            self.data_domain_external_id,
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        """Dump the instance into a json serializable Python data type.

        Args:
            camel_case (bool): Use camelCase for attribute names. Defaults to True.

        Returns:
            dict[str, Any]: A dictionary representation of the instance.
        """
        ret = super().dump(camel_case=camel_case)

        for name, prop in ret.items():
            if hasattr(prop, "dump"):
                ret[name] = prop.dump(camel_case=camel_case)
        return ret

    def as_write(self) -> TransformationWrite:
        """Returns this TransformationWrite instance."""
        return self


class TransformationUpdate(CogniteUpdate):
    """Changes applied to transformation

    Args:
        id (int): A server-generated ID for the object.
        external_id (str): External Id provided by client. Should be unique within the project.
    """

    class _PrimitiveTransformationUpdate(CognitePrimitiveUpdate):
        def set(self, value: Any) -> TransformationUpdate:
            return self._set(value)

    class _ListTransformationUpdate(CogniteListUpdate):
        def set(self, value: list) -> TransformationUpdate:
            return self._set(value)

        def add(self, value: list) -> TransformationUpdate:
            return self._add(value)

        def remove(self, value: list) -> TransformationUpdate:
            return self._remove(value)

    @property
    def external_id(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "externalId")

    @property
    def name(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "name")

    @property
    def destination(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "destination")

    @property
    def conflict_mode(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "conflictMode")

    @property
    def query(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "query")

    @property
    def source_oidc_credentials(self) -> _PrimitiveTransformationUpdate:
        # Todo: Remove this warning in the next major version of the SDK.
        warnings.warn(
            "Setting source_oidc_credentials is deprecated. Use source_nonce instead. "
            "This will be removed in the next major version of the SDK.",
            DeprecationWarning,
            stacklevel=2,
        )
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "sourceOidcCredentials")

    @property
    def destination_oidc_credentials(self) -> _PrimitiveTransformationUpdate:
        # Todo: Remove this warning in the next major version of the SDK.
        warnings.warn(
            "Setting destination_oidc_credentials is deprecated. Use destination_nonce instead."
            " This will be removed in the next major version of the SDK.",
            DeprecationWarning,
            stacklevel=2,
        )

        return TransformationUpdate._PrimitiveTransformationUpdate(self, "destinationOidcCredentials")

    @property
    def source_nonce(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "sourceNonce")

    @property
    def destination_nonce(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "destinationNonce")

    @property
    def is_public(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "isPublic")

    @property
    def ignore_null_fields(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "ignoreNullFields")

    @property
    def data_set_id(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "dataSetId")

    @property
    def data_domain_external_id(self) -> _PrimitiveTransformationUpdate:
        return TransformationUpdate._PrimitiveTransformationUpdate(self, "dataDomainExternalId")

    @property
    def tags(self) -> _ListTransformationUpdate:
        return TransformationUpdate._ListTransformationUpdate(self, "tags")

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        obj = super().dump()

        for update in obj.get("update", {}).values():
            item = update.get("set")
            if isinstance(item, (TransformationDestination, OidcCredentials, NonceCredentials)):
                update["set"] = item.dump(camel_case=camel_case)
        return obj

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("external_id", is_nullable=False),
            PropertySpec("name", is_nullable=False),
            PropertySpec("destination", is_nullable=False),
            PropertySpec("conflict_mode", is_nullable=False),
            PropertySpec("query", is_nullable=False),
            PropertySpec("source_oidc_credentials"),
            PropertySpec("destination_oidc_credentials"),
            PropertySpec("source_nonce"),
            PropertySpec("destination_nonce"),
            PropertySpec("is_public", is_nullable=False),
            PropertySpec("ignore_null_fields", is_nullable=False),
            PropertySpec("data_set_id"),
            PropertySpec("data_domain_external_id"),
            PropertySpec("tags", is_list=True),
        ]


class TransformationWriteList(CogniteResourceList[TransformationWrite], ExternalIDTransformerMixin):
    _RESOURCE = TransformationWrite


class TransformationList(WriteableCogniteResourceList[TransformationWrite, Transformation], IdTransformerMixin):
    _RESOURCE = Transformation

    def as_write(self) -> TransformationWriteList:
        return TransformationWriteList([transformation.as_write() for transformation in self.data])


class TagsFilter:
    @abstractmethod
    def dump(self) -> dict[str, Any]: ...


class ContainsAny(TagsFilter):
    """Return transformations that has one of the tags specified.

    Args:
        tags (list[str] | None): The resource item contains at least one of the listed tags. The tags are defined by a list of external ids.

    Examples:

            List only resources marked as a PUMP or as a VALVE:

                >>> from cognite.client.data_classes.transformations import ContainsAny
                >>> my_tag_filter = ContainsAny(tags=["PUMP", "VALVE"])
    """

    def __init__(self, tags: list[str] | None = None) -> None:
        self.tags = tags

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        contains_any_key = "containsAny" if camel_case else "contains_any"
        return {contains_any_key: self.tags}


class TransformationFilter(CogniteFilter):
    """No description.

    Args:
        include_public (bool): Whether public transformations should be included in the results. The default is true.
        name_regex (str | None): Regex expression to match the transformation name
        query_regex (str | None): Regex expression to match the transformation query
        destination_type (str | None): Transformation destination resource name to filter by.
        conflict_mode (Literal['abort', 'delete', 'update', 'upsert'] | None): Filters by a selected transformation action type: abort, upsert, update, delete
        cdf_project_name (str | None): Project name to filter by configured source and destination project
        has_blocked_error (bool | None): Whether only the blocked transformations should be included in the results.
        created_time (dict[str, Any] | TimestampRange | None): Range between two timestamps
        last_updated_time (dict[str, Any] | TimestampRange | None): Range between two timestamps
        data_set_ids (list[dict[str, Any]] | None): Return only transformations in the specified data sets with these ids, e.g. [{"id": 1}, {"externalId": "foo"}].
        tags (TagsFilter | None): Return only the resource matching the specified tags constraints. It only supports ContainsAny as of now.
        data_domain_external_ids (list[str] | None): Return only transformations belonging to one of the specified data domains, e.g. ["my-domain"].
    """

    def __init__(
        self,
        include_public: bool = True,
        name_regex: str | None = None,
        query_regex: str | None = None,
        destination_type: str | None = None,
        conflict_mode: Literal["abort", "delete", "update", "upsert"] | None = None,
        cdf_project_name: str | None = None,
        has_blocked_error: bool | None = None,
        created_time: dict[str, Any] | TimestampRange | None = None,
        last_updated_time: dict[str, Any] | TimestampRange | None = None,
        data_set_ids: list[dict[str, Any]] | None = None,
        tags: TagsFilter | None = None,
        data_domain_external_ids: list[str] | None = None,
    ) -> None:
        self.include_public = include_public
        self.name_regex = name_regex
        self.query_regex = query_regex
        self.destination_type = destination_type
        self.conflict_mode = conflict_mode
        self.has_blocked_error = has_blocked_error
        self.cdf_project_name = cdf_project_name
        self.created_time = created_time
        self.last_updated_time = last_updated_time
        self.data_set_ids = data_set_ids
        self.tags = tags
        self.data_domain_external_ids = data_domain_external_ids

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        obj = super().dump(camel_case=camel_case)
        if (value := obj.pop("includePublic" if camel_case else "include_public", None)) is not None:
            obj["isPublic" if camel_case else "is_public"] = value

        if (value := obj.pop("tags", None)) is not None:
            obj["tags"] = value.dump(camel_case)
        return obj


class TransformationPreviewResult(CogniteResource):
    """Allows previewing the result of a sql transformation before executing it.

    Args:
        schema (TransformationSchemaColumnList): List of column descriptions.
        results (list[dict]): List of resulting rows. Each row is a dictionary where the key is the column name and the value is the entry.
    """

    def __init__(
        self,
        schema: TransformationSchemaColumnList,
        results: list[dict],
    ) -> None:
        self.schema = schema
        self.results = results

    @classmethod
    def _load(cls, resource: dict) -> TransformationPreviewResult:
        return cls(
            schema=TransformationSchemaColumnList._load(resource["schema"]["items"]),
            results=resource["results"].get("items", []),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        """Dump the instance into a json serializable Python data type.

        Args:
            camel_case (bool): Use camelCase for attribute names. Defaults to True.

        Returns:
            dict[str, Any]: A dictionary representation of the instance.
        """
        return {
            "schema": {"items": self.schema.dump(camel_case=camel_case)},
            "results": {"items": self.results},
        }
