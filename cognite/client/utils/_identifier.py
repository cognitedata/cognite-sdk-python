from __future__ import annotations

import numbers
from abc import ABC
from collections.abc import Sequence
from dataclasses import dataclass
from typing import (
    Any,
    ClassVar,
    Generic,
    Literal,
    NoReturn,
    Protocol,
    Self,
    TypeVar,
    cast,
    overload,
)

from cognite.client._constants import MAX_VALID_INTERNAL_ID
from cognite.client.utils._auxiliary import exactly_one_is_not_none, split_into_chunks
from cognite.client.utils.useful_types import SequenceNotStr


def _resolve_data_modeling_id(data: Any, cls: type, *, allow_version: bool) -> tuple[str, str, str | None]:
    match data:
        # Attempt loading of sequence-like input:
        case (space, xid):
            return space, xid, None
        case (space, xid, version) if allow_version:
            return space, xid, version
        case (*_,):
            expected = "2 or 3" if allow_version else "2"
            raise ValueError(f"Cannot load {data} into {cls}, expected exactly {expected} elements, got {len(data)}")

        # Attempt loading of mapping-like input:
        case {"space": space, "externalId": xid}:
            return space, xid, data.get("version") if allow_version else None
        case {"space": space, "external_id": xid}:
            return space, xid, data.get("version") if allow_version else None
        case {**_unused}:
            raise KeyError("Missing one or more keys 'space' and/or 'externalId' / 'external_id'")

        case _:
            raise TypeError(f"Cannot load {data} into {cls}, invalid type={type(data)}")


@dataclass(frozen=True)
class InstanceId:
    _instance_type: ClassVar[Literal["node", "edge"]]
    space: str
    external_id: str

    def dump(self, camel_case: bool = True, include_instance_type: bool = True) -> dict[str, str]:
        return {"space": self.space, "externalId" if camel_case else "external_id": self.external_id}

    @overload
    @classmethod
    def _load_if(cls, data: None) -> None: ...

    @overload
    @classmethod
    def _load_if(cls, data: dict[str, str] | tuple[str, str] | Self) -> Self: ...

    @classmethod
    def _load_if(cls, data: dict[str, str] | tuple[str, str] | Self | None) -> Self | None:
        if data is None:
            return None
        return cls.load(data)

    load_if = _load_if  # InstanceId has no private load method so these are the same

    @classmethod
    def load(cls, data: dict[str, str] | tuple[str, str] | Self) -> Self:
        if isinstance(data, cls):
            return data
        space, xid, _ = _resolve_data_modeling_id(data, cls, allow_version=False)
        return cls(space=space, external_id=xid)

    @property
    def instance_type(self) -> Literal["node", "edge"]:
        return self._instance_type

    def as_tuple(self) -> tuple[str, str]:
        return self.space, self.external_id

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(space={self.space!r}, external_id={self.external_id!r})"


@dataclass(frozen=True)
class RecordId(InstanceId):
    """Identifier for a record in a stream.

    Args:
        space (str): Space the record belongs to.
        external_id (str): External ID of the record.
    """

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return self.dump(camel_case=camel_case)

    def as_primitive(self) -> NoReturn:
        raise AttributeError(f"Not supported for {type(self).__name__}")


T_InstanceId = TypeVar("T_InstanceId", bound=InstanceId)

T_ID = TypeVar("T_ID", int, str, InstanceId)


class IdentifierCore(Protocol):
    def as_dict(self, camel_case: bool = True) -> dict: ...

    def as_primitive(self) -> str | int: ...


class Identifier(Generic[T_ID]):
    def __init__(self, value: T_ID) -> None:
        if not isinstance(value, (int, str, InstanceId)):
            raise TypeError(f"Expected id/external_id to be of type int or str, got {value} of type {type(value)}")
        self.__value: T_ID = value

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, Identifier):
            return self.__value == other.__value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.__value)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.__value!r} [{self.name(camel_case=False)}])"

    @classmethod
    def of_either(
        cls, id_: int | None, external_id: str | None, instance_id: InstanceId | tuple[str, str] | None = None
    ) -> Identifier:
        if id_ is external_id is instance_id is None:
            raise ValueError("Exactly one of id, external id, or instance_id must be specified, got neither")
        elif id_ is not None:
            if external_id is not None or instance_id is not None:
                raise ValueError("Exactly one of id, external id, or instance_id must be specified, got multiple")
            elif not isinstance(id_, int):
                raise TypeError(f"Invalid id, expected int, got {type(id_)}")
            elif not 1 <= id_ <= MAX_VALID_INTERNAL_ID:
                raise ValueError(f"Invalid id, must satisfy: 1 <= id <= {MAX_VALID_INTERNAL_ID}")
        elif external_id is not None:
            if instance_id is not None:
                raise ValueError("Exactly one of id, external id, or instance_id must be specified, got multiple")
            elif not isinstance(external_id, str):
                raise TypeError(f"Invalid external_id, expected str, got {type(external_id)}")
        elif instance_id is not None:
            if isinstance(instance_id, dict | tuple):
                instance_id = InstanceId.load(instance_id)
            if not isinstance(instance_id, InstanceId):
                raise TypeError(f"Invalid instance_id, expected InstanceId, got {type(instance_id)}")
        return Identifier(next(idx for idx in (id_, external_id, instance_id) if idx is not None))

    @classmethod
    def load(
        cls, id: int | None = None, external_id: str | None = None, instance_id: InstanceId | None = None
    ) -> Identifier:
        if id is not None:
            return Identifier(id)
        if external_id is not None:
            return Identifier(external_id)
        if instance_id is not None:
            return Identifier(instance_id)
        raise ValueError("At least one of id, external id, instance_id must be specified")

    def name(self, camel_case: bool = False) -> str:
        if self.is_id:
            return "id"
        elif self.is_instance_id:
            return "instanceId" if camel_case else "instance_id"
        else:
            return "externalId" if camel_case else "external_id"

    def as_primitive(self) -> T_ID:
        return self.__value

    @property
    def is_id(self) -> bool:
        return isinstance(self.__value, int)

    @property
    def is_external_id(self) -> bool:
        return isinstance(self.__value, str)

    @property
    def is_instance_id(self) -> bool:
        return isinstance(self.__value, InstanceId)

    def as_dict(self, camel_case: bool = True) -> dict[str, T_ID]:
        if isinstance(self.__value, InstanceId):
            return {self.name(camel_case): self.__value.dump(camel_case=camel_case, include_instance_type=False)}  # type: ignore[dict-item]
        else:
            return {self.name(camel_case): self.__value}

    def as_tuple(self, camel_case: bool = True) -> tuple[str, T_ID]:
        return self.name(camel_case), self.__value


class UserIdentifier:
    def __init__(self, value: str) -> None:
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "userIdentifier" if camel_case else "user_identifier"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class Username:
    def __init__(self, value: str) -> None:
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "username"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class Tablename:
    def __init__(self, value: str) -> None:
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "tablename"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class DataProductVersionIdentifier:
    def __init__(self, value: str) -> None:
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "version"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class LimitId:
    def __init__(self, value: str) -> None:
        if not isinstance(value, str):
            raise TypeError(f"Expected limitId to be of type str, got {value} of type {type(value)}")
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "limitId" if camel_case else "limit_id"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class MeterId:
    def __init__(self, value: str) -> None:
        if not isinstance(value, str):
            raise TypeError(f"Expected meterId to be of type str, got {value} of type {type(value)}")
        self.__value = value

    def name(self, camel_case: bool = False) -> str:
        return "meterId" if camel_case else "meter_id"

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {self.name(camel_case): self.__value}

    def as_primitive(self) -> str:
        return self.__value


class WorkflowVersionIdentifier:
    def __init__(self, version: str, workflow_external_id: str) -> None:
        self.__version = version
        self.__workflow_external_id = workflow_external_id

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        return {
            "version": self.__version,
            ("workflowExternalId" if camel_case else "workflow_external_id"): self.__workflow_external_id,
        }

    def as_primitive(self) -> NoReturn:
        raise AttributeError(f"Not supported for {type(self).__name__} implementation")


class DataModelingIdentifier:
    def __init__(
        self,
        space: str,
        external_id: str | None = None,
        version: str | None = None,
        instance_type: Literal["node", "edge"] | None = None,
    ):
        self.__space = space
        self.__external_id = external_id
        self.__version = version
        self.__instance_type = instance_type

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        output = {"space": self.__space}
        if self.__external_id is not None:
            key = "externalId" if camel_case else "external_id"
            output[key] = self.__external_id
        if self.__version is not None:
            output["version"] = self.__version
        if self.__instance_type is not None:
            output["instanceType"] = self.__instance_type
        return output

    def as_primitive(self) -> NoReturn:
        raise AttributeError(f"Not supported for {type(self).__name__} implementation")


class ExternalId(Identifier[str]): ...


class InternalId(Identifier[int]): ...


class PrincipalIdentifier:
    def __init__(self, id: str | None = None, external_id: str | None = None) -> None:
        if not exactly_one_is_not_none(id, external_id):
            raise ValueError("Exactly one of id or external_id must be specified, got both or neither.")
        if id is not None and not isinstance(id, str):
            raise TypeError(f"Expected id to be of type str, got {type(id)}")
        if external_id is not None and not isinstance(external_id, str):
            raise TypeError(f"Expected external_id to be of type str, got {type(external_id)}")
        self.__id = id
        self.__external_id = external_id

    def as_dict(self, camel_case: bool = True) -> dict[str, str]:
        output: dict[str, str] = {}
        if self.__id is not None:
            output["id"] = self.__id
        if self.__external_id is not None:
            output["externalId" if camel_case else "external_id"] = self.__external_id
        return output

    def as_primitive(self) -> str:
        if self.__id is not None:
            return self.__id
        if self.__external_id is not None:
            return self.__external_id
        raise ValueError("Neither id nor external_id is set, cannot return primitive value")


T_Identifier = TypeVar("T_Identifier", bound=IdentifierCore)


class IdentifierSequenceCore(Generic[T_Identifier], ABC):
    def __init__(self, identifiers: list[T_Identifier], is_singleton: bool) -> None:
        self._identifiers = identifiers
        self.__is_singleton = is_singleton

    def __len__(self) -> int:
        return len(self._identifiers)

    def __getitem__(self, item: int) -> T_Identifier:
        return self._identifiers[item]

    def is_singleton(self) -> bool:
        return self.__is_singleton

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one of id or external_id (or instance_id if accepted) must be specified")

    def as_singleton(self) -> SingletonIdentifierSequence:
        self.assert_singleton()
        return cast(SingletonIdentifierSequence, self)

    def chunked(self: T_IdentifierSequenceCore, chunk_size: int) -> list[T_IdentifierSequenceCore]:
        return [
            type(self)(chunk, is_singleton=self.is_singleton())
            for chunk in split_into_chunks(self._identifiers, chunk_size)
        ]

    def as_dicts(self) -> list[dict[str, int | str]]:
        return [identifier.as_dict() for identifier in self._identifiers]

    def as_primitives(self) -> list[int | str]:
        return [identifier.as_primitive() for identifier in self._identifiers]

    def are_unique(self) -> bool:
        return len(self) == len(set(self.as_primitives()))

    @staticmethod
    def unwrap_identifier(identifier: str | int | dict) -> str | int | InstanceId:
        if isinstance(identifier, (str, int)):
            return identifier
        if "externalId" in identifier:
            return identifier["externalId"]
        if "id" in identifier:
            return identifier["id"]
        if "space" in identifier:
            return identifier["space"]
        if "instanceId" in identifier:
            return InstanceId.load(identifier["instanceId"])
        raise ValueError(f"{identifier} does not contain 'id' or 'externalId', or 'space'")

    @staticmethod
    def extract_identifiers(dct: dict[str, Any]) -> dict[str, str | int]:
        """An API payload might look like {"id": 1, "before": "2w-ago", ...}. This function extracts the identifiers"""
        return {k: dct[k] for k in ("id", "externalId", "instanceId") if k in dct}


T_IdentifierSequenceCore = TypeVar("T_IdentifierSequenceCore", bound=IdentifierSequenceCore)


class IdentifierSequence(IdentifierSequenceCore[Identifier]):
    @overload
    @classmethod
    def of(cls, *ids: list[int | str | InstanceId]) -> IdentifierSequence: ...

    @overload
    @classmethod
    def of(cls, *ids: int | str | InstanceId) -> IdentifierSequence: ...

    @classmethod
    def of(cls, *ids: int | str | InstanceId | Sequence[int | str | InstanceId]) -> IdentifierSequence:
        if len(ids) == 1 and isinstance(ids[0], Sequence) and not isinstance(ids[0], str):
            return cls([Identifier(val) for val in ids[0]], is_singleton=False)
        else:
            return cls([Identifier(val) for val in ids], is_singleton=len(ids) == 1)

    @classmethod
    def load(
        cls,
        ids: int | Sequence[int] | None = None,
        external_ids: str | Sequence[str] | SequenceNotStr[str] | None = None,
        instance_ids: InstanceId
        | Sequence[InstanceId | tuple[str, str] | dict[str, str]]
        | tuple[str, str]
        | dict[str, str]
        | None = None,
        *,
        id_name: str = "",
    ) -> IdentifierSequence:
        if id_name and not id_name.endswith("_"):
            id_name += "_"
        value_passed_as_primitive = False
        all_identifiers: list[int | str | InstanceId] = []

        if ids is not None:
            if isinstance(ids, numbers.Integral):
                value_passed_as_primitive = True
                all_identifiers.append(int(ids))
            elif isinstance(ids, Sequence) and not isinstance(ids, str):
                all_identifiers.extend([int(id_) for id_ in ids])
            else:
                raise TypeError(f"{id_name}ids must be of type int or Sequence[int]. Found {type(ids)}")

        if external_ids is not None:
            if isinstance(external_ids, str):
                value_passed_as_primitive = True
                all_identifiers.append(external_ids)
            elif isinstance(external_ids, Sequence):
                all_identifiers.extend([str(extid) for extid in external_ids])
            else:
                raise TypeError(
                    f"{id_name}external_ids must be of type str or SequenceNotStr[str]. Found {type(external_ids)}"
                )
        if instance_ids is not None:
            if isinstance(instance_ids, InstanceId | dict) or (
                isinstance(instance_ids, tuple) and len(instance_ids) == 2
            ):
                value_passed_as_primitive = True
                all_identifiers.append(InstanceId.load(instance_ids))  # type: ignore[arg-type]
            elif isinstance(instance_ids, Sequence):
                all_identifiers.extend([InstanceId.load(instance_id) for instance_id in instance_ids])  # type: ignore[arg-type]
            else:
                raise TypeError(
                    f"{id_name}instance_ids must be of type InstanceId or Sequence[InstanceId]. Found {type(instance_ids)}"
                )

        is_singleton = value_passed_as_primitive and len(all_identifiers) == 1
        return cls(identifiers=[Identifier(val) for val in all_identifiers], is_singleton=is_singleton)


class IdentifierSequenceWithInstanceId(IdentifierSequence):
    # TODO: Remove 'instanceId' above and move here instead (and update usage where appropriate...)
    #       to avoid error messages mentioning instance ID where it's not relevant, and be more
    #       helpful where needed.

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one of id or external_id or instance_id must be specified")


class SingletonIdentifierSequence(IdentifierSequenceCore[Identifier]): ...


class DataModelingIdentifierSequence(IdentifierSequenceCore[DataModelingIdentifier]): ...


class UserIdentifierSequence(IdentifierSequenceCore[UserIdentifier]):
    # TODO: Inferred type from inherited methods 'as_dicts' and 'as_primitives' wrongly include 'int'
    @classmethod
    def load(cls, user_identifiers: str | SequenceNotStr[str]) -> UserIdentifierSequence:
        if isinstance(user_identifiers, str):
            return cls([UserIdentifier(user_identifiers)], is_singleton=True)

        elif isinstance(user_identifiers, Sequence):
            return cls(list(map(UserIdentifier, map(str, user_identifiers))), is_singleton=False)

        raise TypeError(f"user_identifiers must be of type str or SequenceNotStr[str]. Found {type(user_identifiers)}")

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one user identifier (string) must be specified")


class UsernameSequence(IdentifierSequenceCore[Username]):
    @classmethod
    def load(cls, usernames: str | SequenceNotStr[str]) -> UsernameSequence:
        if isinstance(usernames, str):
            return cls([Username(usernames)], is_singleton=True)

        elif isinstance(usernames, Sequence):
            return cls([Username(username) for username in usernames], is_singleton=False)

        raise TypeError(f"usernames must be of type str or SequenceNotStr[str]. Found {type(usernames)}")

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one username (string) must be specified")

    @staticmethod
    def unwrap_identifier(identifier: str | int | dict) -> str | int | InstanceId:
        if isinstance(identifier, str):
            return identifier
        elif isinstance(identifier, dict):
            if "username" in identifier:
                return identifier["username"]
            raise ValueError(f"{identifier} does not contain 'username'.")
        raise TypeError(f"identifier must be of type str or dict. Found {type(identifier)}")


class TablenameSequence(IdentifierSequenceCore[Tablename]):
    @classmethod
    def load(cls, tablenames: str | SequenceNotStr[str]) -> TablenameSequence:
        if isinstance(tablenames, str):
            return cls([Tablename(tablenames)], is_singleton=True)

        elif isinstance(tablenames, Sequence):
            return cls([Tablename(tablename) for tablename in tablenames], is_singleton=False)

        raise TypeError(f"tablenames must be of type str or SequenceNotStr[str]. Found {type(tablenames)}")

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one tablename (string) must be specified")

    @staticmethod
    def unwrap_identifier(identifier: str | int | dict) -> str | int | InstanceId:
        if isinstance(identifier, str):
            return identifier
        elif isinstance(identifier, dict):
            if "tablename" in identifier:
                return identifier["tablename"]
            raise ValueError(f"{identifier} does not contain 'tablename'.")
        raise TypeError(f"identifier must be of type str or dict. Found {type(identifier)}")


class DataProductVersionIdentifierSequence(IdentifierSequenceCore[DataProductVersionIdentifier]):
    @classmethod
    def load(cls, versions: str | SequenceNotStr[str]) -> DataProductVersionIdentifierSequence:
        if isinstance(versions, str):
            return cls([DataProductVersionIdentifier(versions)], is_singleton=True)

        elif isinstance(versions, Sequence):
            return cls([DataProductVersionIdentifier(version) for version in versions], is_singleton=False)

        raise TypeError(f"versions must be of type str or SequenceNotStr[str]. Found {type(versions)}")

    @staticmethod
    def unwrap_identifier(identifier: str | int | dict) -> str | int | InstanceId:
        if isinstance(identifier, str):
            return identifier
        elif isinstance(identifier, dict):
            if "version" in identifier:
                return identifier["version"]
            raise ValueError(f"{identifier} does not contain 'version'.")
        raise TypeError(f"identifier must be of type str or dict. Found {type(identifier)}")


class MeterIdSequence(IdentifierSequenceCore[MeterId]):
    @classmethod
    def load(cls, meter_ids: str | SequenceNotStr[str]) -> MeterIdSequence:
        if isinstance(meter_ids, str):
            return cls([MeterId(meter_ids)], is_singleton=True)
        if isinstance(meter_ids, Sequence):
            return cls([MeterId(m) for m in meter_ids], is_singleton=False)
        raise TypeError(f"meter_ids must be of type str or SequenceNotStr[str]. Found {type(meter_ids)}")

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one meter ID (string) must be specified")

    @staticmethod
    def unwrap_identifier(identifier: str | int | dict) -> str:
        if isinstance(identifier, str):
            return identifier
        if isinstance(identifier, dict) and "meterId" in identifier:
            return identifier["meterId"]
        raise ValueError(f"{identifier} does not contain 'meterId'.")


class WorkflowVersionIdentifierSequence(IdentifierSequenceCore[WorkflowVersionIdentifier]):
    @classmethod
    def load(cls, workflow_ids: Sequence[dict]) -> WorkflowVersionIdentifierSequence:
        if len(workflow_ids) == 1 and isinstance(workflow_ids[0], dict):
            return cls(
                [
                    WorkflowVersionIdentifier(
                        version=workflow_ids[0]["version"], workflow_external_id=workflow_ids[0]["workflowExternalId"]
                    )
                ],
                is_singleton=True,
            )
        elif isinstance(workflow_ids, Sequence) and workflow_ids and isinstance(workflow_ids[0], dict):
            return cls(
                [WorkflowVersionIdentifier(entry["version"], entry["workflowExternalId"]) for entry in workflow_ids],
                is_singleton=False,
            )
        raise TypeError(f"WorkflowIdentifier must be of type str or Sequence[str]. Found {type(workflow_ids)}")

    def assert_singleton(self) -> None:
        if not self.is_singleton():
            raise ValueError("Exactly one workflow version must be specified")

    @staticmethod
    def unwrap_identifier(identifier: str | dict) -> str | tuple[str, str]:  # type: ignore[override]
        if isinstance(identifier, str):
            return identifier
        if "workflowExternalId" in identifier and "version" in identifier:
            return identifier["workflowExternalId"], identifier["version"]
        raise ValueError(f"{identifier} does not contain both 'workflowExternalId' and 'version'")


class PrincipalIdentifierSequence(IdentifierSequenceCore[PrincipalIdentifier]):
    @classmethod
    def load(
        cls,
        ids: str | SequenceNotStr[str] | None = None,
        external_ids: str | SequenceNotStr[str] | None = None,
    ) -> PrincipalIdentifierSequence:
        return cls(
            identifiers=PrincipalIdentifierSequence._load_identifiers(ids, external_ids),
            is_singleton=(isinstance(ids, str) and external_ids is None)
            or (isinstance(external_ids, str) and ids is None),
        )

    @staticmethod
    def _load_identifiers(
        ids: str | SequenceNotStr[str] | None,
        external_ids: str | SequenceNotStr[str] | None,
    ) -> list[PrincipalIdentifier]:
        identifiers: list[PrincipalIdentifier] = []
        if ids is not None:
            if isinstance(ids, str):
                identifiers.append(PrincipalIdentifier(id=ids))
            elif isinstance(ids, Sequence):
                identifiers.extend([PrincipalIdentifier(id=id_) for id_ in ids])
            else:
                raise TypeError(f"ids must be of type str or Sequence[str]. Found {type(ids)}")

        if external_ids is not None:
            if isinstance(external_ids, str):
                identifiers.append(PrincipalIdentifier(external_id=external_ids))
            elif isinstance(external_ids, Sequence):
                identifiers.extend([PrincipalIdentifier(external_id=extid) for extid in external_ids])
            else:
                raise TypeError(f"external_ids must be of type str or Sequence[str]. Found {type(external_ids)}")
        return identifiers
