import warnings
from datetime import datetime

import pytest

from cognite.client.data_classes.data_modeling.cdm.v1 import Cognite3DModelApply, CogniteSourceableNodeApply
from cognite.client.data_classes.data_modeling.extractor_extensions.v1 import (
    CogniteExtractorFile,
    CogniteExtractorFileApply,
)


class TestSourceable:
    def test_dump_load(self) -> None:
        today = datetime.today()
        source = CogniteSourceableNodeApply(
            "sp_data_space",
            "my_source",
            source_id="source_id",
            source=("sp_data_space", "sap"),
            source_context="imagination",
            source_created_time=today,
            source_updated_time=today,
            source_created_user="Anders",
            source_updated_user="Anders",
        )

        assert source.dump() == {
            "space": "sp_data_space",
            "externalId": "my_source",
            "instanceType": "node",
            "sources": [
                {
                    "source": {
                        "space": "cdf_cdm",
                        "externalId": "CogniteSourceable",
                        "version": "v1",
                        "type": "view",
                    },
                    "properties": {
                        "source": {"space": "sp_data_space", "externalId": "sap"},
                        "sourceContext": "imagination",
                        "sourceId": "source_id",
                        "sourceCreatedTime": today.isoformat(timespec="milliseconds"),
                        "sourceUpdatedTime": today.isoformat(timespec="milliseconds"),
                        "sourceCreatedUser": "Anders",
                        "sourceUpdatedUser": "Anders",
                    },
                }
            ],
        }


class TestModel3D:
    def test_dump(self) -> None:
        my_model = Cognite3DModelApply(
            "sp_data_space",
            "my_model",
            name="The model",
            description="A model",
            model_type="PointCloud",
            aliases=["alias1", "alias2"],
            tags=["tag1", "tag2"],
        )

        dumped = my_model.dump()
        assert dumped == {
            "space": "sp_data_space",
            "externalId": "my_model",
            "instanceType": "node",
            "sources": [
                {
                    "source": {
                        "space": "cdf_cdm",
                        "externalId": "Cognite3DModel",
                        "version": "v1",
                        "type": "view",
                    },
                    "properties": {
                        "name": "The model",
                        "description": "A model",
                        "type": "PointCloud",
                        "aliases": ["alias1", "alias2"],
                        "tags": ["tag1", "tag2"],
                        "thumbnail": None,
                    },
                }
            ],
        }
        dumped_and_loaded = Cognite3DModelApply.load(dumped)
        assert dumped_and_loaded == my_model


@pytest.mark.parametrize("camel_case", [True, False])
def test_extractor_file_apply_strips_system_managed_fields(camel_case: bool) -> None:
    file_apply = CogniteExtractorFileApply(
        space="sp_data_space",
        external_id="my_file",
        is_uploaded=True,
        uploaded_time=datetime.now(),
    )
    with pytest.warns(UserWarning, match="system-managed and cannot be modified") as record:
        dumped = file_apply.dump(camel_case)

    assert len(record) == 2
    properties = dumped["sources"][0]["properties"]
    assert not {"isUploaded", "uploadedTime"} & set(properties)


def test_extractor_file_apply_no_warning_when_unset_or_after_as_write() -> None:
    file_read = CogniteExtractorFile(
        space="sp_data_space",
        external_id="my_file",
        version=1,
        last_updated_time=0,
        created_time=0,
        is_uploaded=True,
        uploaded_time=datetime.now(),
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        properties = file_read.as_write().dump()["sources"][0]["properties"]
    assert "isUploaded" not in properties
    assert "uploadedTime" not in properties
