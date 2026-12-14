from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any, Literal, overload

from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.raw import Database, DatabaseList, DatabaseWrite
from cognite.client.utils._auxiliary import split_into_chunks, unpack_items, unpack_items_in_payload, wrap_single
from cognite.client.utils._concurrency import AsyncSDKTask, execute_async_tasks
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._validation import assert_type
from cognite.client.utils.useful_types import SequenceNotStr


class RawDatabasesAPI(APIClient):
    _RESOURCE_PATH = "/raw/dbs"
    _UPDATE_LIMIT = 1000

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._data_domain_warning = FeaturePreviewWarning(
            api_maturity="alpha", sdk_maturity="alpha", feature_name="Data domains for Raw databases", pluralize=True
        )

    def _get_semaphore(self, operation: Literal["read", "write", "delete"]) -> asyncio.BoundedSemaphore:
        from cognite.client import global_config

        return global_config.concurrency_settings.raw._semaphore_factory(
            operation, project=self._cognite_client.config.project
        )

    @overload
    def __call__(
        self,
        chunk_size: None = None,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> AsyncIterator[Database]: ...

    @overload
    def __call__(
        self,
        chunk_size: int,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> AsyncIterator[DatabaseList]: ...

    async def __call__(
        self,
        chunk_size: int | None = None,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> AsyncIterator[Database] | AsyncIterator[DatabaseList]:
        """Iterate over databases

        Fetches dbs as they are iterated over, so you keep a limited number of dbs in memory.

        Args:
            chunk_size (int | None): Number of dbs to return in each chunk. Defaults to yielding one db a time.
            limit (int | None): Maximum number of dbs to return. Defaults to return all items.
            data_domain_external_ids (str | SequenceNotStr[str] | None): Only return the databases in these data domains. "UNGOVERNED" is the default data domain. Alpha, uses the alpha API.

        Yields:
            Database | DatabaseList: No description.
        """  # noqa: DOC404
        other_params, headers = self._data_domain_filter(data_domain_external_ids)
        async for item in self._list_generator(
            list_cls=DatabaseList,
            resource_cls=Database,
            chunk_size=chunk_size,
            method="GET",
            limit=limit,
            other_params=other_params,
            headers=headers,
        ):
            yield item

    def _data_domain_filter(
        self, data_domain_external_ids: str | SequenceNotStr[str] | None
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """The query parameter and the alpha header of a filter on data domains, or nothing without one."""
        if data_domain_external_ids is None:
            return None, None
        self._data_domain_warning.warn()
        # The API takes the data domains as one comma separated parameter. A single data domain is wrapped,
        # joining the string itself would split it into characters.
        return {"dataDomainExternalIds": ",".join(wrap_single(data_domain_external_ids))}, {"cdf-version": "alpha"}

    @overload
    async def create(self, name: str, data_domain_external_id: str | None = None) -> Database: ...

    @overload
    async def create(self, name: list[str], data_domain_external_id: str | None = None) -> DatabaseList: ...

    async def create(
        self, name: str | list[str], data_domain_external_id: str | None = None
    ) -> Database | DatabaseList:
        """`Create one or more databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/createDBs>`_.

        Args:
            name (str | list[str]): A db name or list of db names to create.
            data_domain_external_id (str | None): The external ID of the data domain to create the database(s) in. Leave out to create the database(s) in the "UNGOVERNED" data domain. Alpha, uses the alpha API.

        Returns:
            Database | DatabaseList: Database or list of databases that has been created.

        Examples:

            Create a new database:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.raw.databases.create("db1")

            Create a new database in a data domain:

                >>> res = client.raw.databases.create("db1", data_domain_external_id="my-domain")
        """
        assert_type(name, "name", [str, Sequence])
        extra: dict[str, Any] = {}
        api_subversion = None
        if data_domain_external_id is not None:
            self._data_domain_warning.warn()
            extra = {"dataDomainExternalId": data_domain_external_id}
            api_subversion = "alpha"
        if isinstance(name, str):
            items: dict[str, Any] | list[dict[str, Any]] = {"name": name, **extra}
        else:
            items = [{"name": n, **extra} for n in name]
        return await self._create_multiple(
            list_cls=DatabaseList, resource_cls=Database, items=items, api_subversion=api_subversion
        )

    @overload
    async def update(self, item: DatabaseWrite) -> Database: ...

    @overload
    async def update(self, item: Sequence[DatabaseWrite]) -> DatabaseList: ...

    async def update(self, item: DatabaseWrite | Sequence[DatabaseWrite]) -> Database | DatabaseList:
        """`Move one or more databases to another data domain <https://api-docs.cognite.com/20230101/tag/Raw/operation/updateDBs>`_.

        The data domain is the only field of a database that can be updated. It needs WRITE on the whole database in the
        data domain it is in now and in the one it moves to. Setting the data domain it is in already is allowed and
        changes nothing. Alpha, uses the alpha API.

        Args:
            item (DatabaseWrite | Sequence[DatabaseWrite]): The database(s) to move, with the `data_domain_external_id` to move them to.

        Returns:
            Database | DatabaseList: The updated database(s).

        Examples:

            Move a database to a data domain:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes import DatabaseWrite
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.raw.databases.update(
                ...     DatabaseWrite("db1", data_domain_external_id="my-domain")
                ... )
        """
        assert_type(item, "item", [DatabaseWrite, Sequence])
        single_item = isinstance(item, DatabaseWrite)
        items = [item] if isinstance(item, DatabaseWrite) else list(item)
        for db in items:
            assert_type(db, "item", [DatabaseWrite])
            if db.data_domain_external_id is None:
                raise ValueError(f"data_domain_external_id is required to update database {db.name!r}")
        self._data_domain_warning.warn()

        semaphore = self._get_semaphore("write")
        tasks = [
            AsyncSDKTask(
                self._post,
                url_path=self._RESOURCE_PATH + "/update",
                json={
                    "items": [
                        {"name": db.name, "update": {"dataDomainExternalId": {"set": db.data_domain_external_id}}}
                        for db in chunk
                    ]
                },
                api_subversion="alpha",
                semaphore=semaphore,
            )
            for chunk in split_into_chunks(items, self._UPDATE_LIMIT)
        ]
        summary = await execute_async_tasks(tasks)
        summary.raise_compound_exception_if_failed_tasks(
            task_unwrap_fn=unpack_items_in_payload, task_list_element_unwrap_fn=lambda el: el["name"]
        )
        updated = summary.joined_results(unpack_items)
        if single_item:
            return Database._load(updated[0])._maybe_set_client_ref(self._cognite_client)
        return DatabaseList._load(updated)._maybe_set_client_ref(self._cognite_client)

    async def delete(self, name: str | SequenceNotStr[str], recursive: bool = False) -> None:
        """`Delete one or more databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/deleteDBs>`_.

        Args:
            name (str | SequenceNotStr[str]): A db name or list of db names to delete.
            recursive (bool): Recursively delete all tables in the database(s).

        Examples:

            Delete a list of databases:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> client.raw.databases.delete(["db1", "db2"])
        """
        assert_type(name, "name", [str, Sequence])
        if isinstance(name, str):
            name = [name]
        semaphore = self._get_semaphore("delete")
        tasks = [
            AsyncSDKTask(
                self._post,
                url_path=self._RESOURCE_PATH + "/delete",
                json={"items": [{"name": n} for n in chunk], "recursive": recursive},
                semaphore=semaphore,
            )
            for chunk in split_into_chunks(name, self._DELETE_LIMIT)
        ]
        summary = await execute_async_tasks(tasks)
        summary.raise_compound_exception_if_failed_tasks(
            task_unwrap_fn=unpack_items_in_payload, task_list_element_unwrap_fn=lambda el: el["name"]
        )

    async def list(
        self,
        limit: int | None = DEFAULT_LIMIT_READ,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> DatabaseList:
        """`List databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/getDBs>`_.

        Args:
            limit (int | None): Maximum number of databases to return. Defaults to 25. Set to -1, float("inf") or None to return all items.
            data_domain_external_ids (str | SequenceNotStr[str] | None): Only return the databases in these data domains. "UNGOVERNED" is the default data domain, and a data domain that does not exist matches nothing. Alpha, uses the alpha API.

        Returns:
            DatabaseList: List of requested databases.

        Examples:

            List the first 5 databases:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> db_list = client.raw.databases.list(limit=5)

            Iterate over databases, one-by-one:

                >>> for db in client.raw.databases():
                ...     db  # do something with the db

            Iterate over chunks of databases to reduce memory load:

                >>> for db_list in client.raw.databases(chunk_size=2500):
                ...     db_list  # do something with the dbs

            List the databases in a data domain:

                >>> db_list = client.raw.databases.list(data_domain_external_ids=["my-domain"])
        """
        other_params, headers = self._data_domain_filter(data_domain_external_ids)
        return await self._list(
            list_cls=DatabaseList,
            resource_cls=Database,
            method="GET",
            limit=limit,
            other_params=other_params,
            headers=headers,
        )
