"""
===============================================================================
This file is auto-generated from the Async API modules, - do not edit manually!
===============================================================================
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import overload

from cognite.client import AsyncCogniteClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client._sync_api_client import SyncAPIClient
from cognite.client.data_classes.raw import Database, DatabaseList, DatabaseWrite
from cognite.client.utils._async_helpers import SyncIterator, run_sync
from cognite.client.utils.useful_types import SequenceNotStr


class SyncRawDatabasesAPI(SyncAPIClient):
    """Auto-generated, do not modify manually."""

    def __init__(self, async_client: AsyncCogniteClient) -> None:
        self.__async_client = async_client

    @overload
    def __call__(
        self,
        chunk_size: None = None,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> Iterator[Database]: ...

    @overload
    def __call__(
        self,
        chunk_size: int,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> Iterator[DatabaseList]: ...

    def __call__(
        self,
        chunk_size: int | None = None,
        limit: int | None = None,
        data_domain_external_ids: str | SequenceNotStr[str] | None = None,
    ) -> Iterator[Database] | Iterator[DatabaseList]:
        """
        Iterate over databases

        Fetches dbs as they are iterated over, so you keep a limited number of dbs in memory.

        Args:
            chunk_size (int | None): Number of dbs to return in each chunk. Defaults to yielding one db a time.
            limit (int | None): Maximum number of dbs to return. Defaults to return all items.
            data_domain_external_ids (str | SequenceNotStr[str] | None): Only return the databases in these data domains. "UNGOVERNED" is the default data domain. Alpha, uses the alpha API.

        Yields:
            Database | DatabaseList: No description.
        """  # noqa: DOC404
        yield from SyncIterator(
            self.__async_client.raw.databases(
                chunk_size=chunk_size, limit=limit, data_domain_external_ids=data_domain_external_ids
            )
        )  # type: ignore [misc]

    @overload
    def create(self, name: str, data_domain_external_id: str | None = None) -> Database: ...

    @overload
    def create(self, name: list[str], data_domain_external_id: str | None = None) -> DatabaseList: ...

    def create(self, name: str | list[str], data_domain_external_id: str | None = None) -> Database | DatabaseList:
        """
        `Create one or more databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/createDBs>`_.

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
        return run_sync(
            self.__async_client.raw.databases.create(name=name, data_domain_external_id=data_domain_external_id)
        )

    @overload
    def update(self, item: DatabaseWrite) -> Database: ...

    @overload
    def update(self, item: Sequence[DatabaseWrite]) -> DatabaseList: ...

    def update(self, item: DatabaseWrite | Sequence[DatabaseWrite]) -> Database | DatabaseList:
        """
        `Move one or more databases to another data domain <https://api-docs.cognite.com/20230101/tag/Raw/operation/updateDBs>`_.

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
        return run_sync(self.__async_client.raw.databases.update(item=item))

    def delete(self, name: str | SequenceNotStr[str], recursive: bool = False) -> None:
        """
        `Delete one or more databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/deleteDBs>`_.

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
        return run_sync(self.__async_client.raw.databases.delete(name=name, recursive=recursive))

    def list(
        self, limit: int | None = DEFAULT_LIMIT_READ, data_domain_external_ids: str | SequenceNotStr[str] | None = None
    ) -> DatabaseList:
        """
        `List databases <https://api-docs.cognite.com/20230101/tag/Raw/operation/getDBs>`_.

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
        return run_sync(
            self.__async_client.raw.databases.list(limit=limit, data_domain_external_ids=data_domain_external_ids)
        )
