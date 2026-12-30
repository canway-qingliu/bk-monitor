"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.
"""

from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest

from constants.common import DEFAULT_TENANT_ID
from metadata.models import ClusterInfo, DataSourceResultTable, Space
from metadata.models.space.query_router import compose_query_route, normalize_query_router_config
from rum.core.discover.precalculation.constants import (
    RUM_PRECALCULATE_RESULT_TABLE_OPTION,
    RumGlobalTablePrefix,
)
from rum.core.discover.precalculation.storage import GLOBAL_CONFIG_BK_BIZ_ID, RumPrecalculateStorage
from rum.core.handlers.application_helper import RumApplicationHelper
from rum.models import RumApplication
from rum.models.datalink import DataLink


@pytest.fixture(autouse=True)
def es_clusters(mocker):
    clusters = mocker.patch.object(ClusterInfo.objects, "filter")
    clusters.return_value.values_list.return_value = [10, 42, 99]
    return clusters


class TestWorkerCrontabRegistration:
    def test_rum_precalculate_crontab_points_to_rum_task_tasks(self):
        worker_path = Path(__file__).resolve().parents[2] / "config" / "role" / "worker.py"
        content = worker_path.read_text(encoding="utf-8")
        assert '"rum.task.tasks.check_rum_pre_calculate_fields_update"' in content
        assert '"rum_web.tasks.check_rum_pre_calculate_fields_update"' not in content


class TestDataLinkModel:
    def test_bk_biz_id_is_unique(self):
        assert DataLink._meta.get_field("bk_biz_id").unique
        assert "bk_tenant_id" not in {field.name for field in DataLink._meta.fields}

    def test_create_global_uses_get_or_create(self):
        fake_datalink = SimpleNamespace(bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID, pre_calculate_config={"cluster": []})
        with patch.object(DataLink.objects, "get_or_create", return_value=(fake_datalink, True)) as mock_get_or_create:
            result = DataLink.create_global(pre_calculate_config={"cluster": []})
        assert result is fake_datalink
        mock_get_or_create.assert_called_once_with(
            bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID,
            defaults={"pre_calculate_config": {"cluster": []}},
        )


class TestCreateDefaultAndGetDataLink:
    def test_get_datalink_skips_write_when_table_kind_exists(self):
        existing = SimpleNamespace(
            pk=1,
            bk_biz_id=0,
            pre_calculate_config={
                "cluster": [
                    {"cluster_id": 10, "table_name": f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_1"},
                ]
            },
        )
        with (
            patch.object(DataLink, "get_data_link", return_value=existing),
            patch.object(RumPrecalculateStorage, "_create_default") as mock_create_default,
        ):
            result = RumPrecalculateStorage.get_datalink_or_none("session")

        assert result is existing
        mock_create_default.assert_not_called()

    def test_create_default_initializes_both_session_and_view_for_global(self):
        captured = {}

        def fake_create_global(**kwargs):
            captured.update(kwargs)
            return SimpleNamespace(pk=1, bk_biz_id=0, pre_calculate_config=kwargs["pre_calculate_config"])

        with (
            patch.object(RumApplicationHelper, "get_default_cluster_id", return_value=42) as resolve,
            patch.object(DataLink, "create_global", side_effect=fake_create_global) as mock_create_global,
        ):
            result = RumPrecalculateStorage._create_default("session", None)

        resolve.assert_called_once_with(GLOBAL_CONFIG_BK_BIZ_ID)
        mock_create_global.assert_called_once()
        assert set(captured) == {"pre_calculate_config"}
        clusters = captured["pre_calculate_config"]["cluster"]
        assert clusters == [
            {"cluster_id": 42, "table_name": f"rum_global_{kind}_precalculate_auto_{number}"}
            for kind in ("session", "view")
            for number in (1, 2, 3)
        ]
        assert result.pre_calculate_config == captured["pre_calculate_config"]

    def test_unavailable_es_does_not_become_global_default(self, mocker, es_clusters):
        mocker.patch.object(RumApplicationHelper, "get_default_cluster_id", return_value=11)
        create = mocker.patch.object(DataLink, "create_global")
        assert RumPrecalculateStorage._create_default("session", None) is None
        es_clusters.assert_called_once_with(bk_tenant_id=DEFAULT_TENANT_ID, cluster_type=ClusterInfo.TYPE_ES)
        create.assert_not_called()

    @pytest.mark.parametrize(
        ("existing_ids", "expected_ids"),
        [([42] * 5, [42] * 3), ([10, 42, 99], [10, 42, 99]), ([99, 10], [99, 10, 99])],
    )
    def test_create_default_preserves_existing_tables_and_reuses_their_clusters(self, existing_ids, expected_ids):
        original_config = {
            "cluster": [
                {"cluster_id": cluster_id, "table_name": f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_{number}"}
                for number, cluster_id in enumerate(existing_ids, start=1)
            ]
        }
        locked_datalink = MagicMock()
        locked_datalink.pk = 7
        locked_datalink.bk_biz_id = 0
        locked_datalink.pre_calculate_config = original_config

        qs_mock = MagicMock()
        qs_mock.get.return_value = locked_datalink

        with (
            patch.object(RumApplicationHelper, "get_default_cluster_id", return_value=99) as resolve,
            patch("rum.core.discover.precalculation.storage.transaction.atomic", return_value=nullcontext()),
            patch.object(DataLink.objects, "select_for_update", return_value=qs_mock),
        ):
            result = RumPrecalculateStorage._create_default("view", locked_datalink)

        resolve.assert_not_called()
        qs_mock.get.assert_called_once_with(bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID)
        assert result is locked_datalink
        # Must assign a new dict rather than mutating original_config in place
        assert locked_datalink.pre_calculate_config is not original_config
        assert len(original_config["cluster"]) == len(existing_ids)
        assert locked_datalink.pre_calculate_config["cluster"] == original_config["cluster"] + [
            {"cluster_id": cluster_id, "table_name": f"{RumGlobalTablePrefix.PRECALCULATE_VIEW}_auto_{number}"}
            for number, cluster_id in enumerate(expected_ids, start=1)
        ]
        locked_datalink.save.assert_called_once_with(update_fields=["pre_calculate_config"])

    def test_create_default_uses_assignments_from_locked_datalink(self, mocker):
        stale = DataLink(
            bk_biz_id=0, pre_calculate_config={"cluster": [{"table_name": "shared_view", "cluster_id": 10}]}
        )
        current = RumPrecalculateStorage._build_default_clusters([42, 99, 10], ("view",))
        locked = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": current})
        mocker.patch("rum.core.discover.precalculation.storage.transaction.atomic")
        mocker.patch.object(DataLink.objects, "select_for_update").return_value.get.return_value = locked
        mocker.patch.object(locked, "save")

        result = RumPrecalculateStorage._create_default("session", stale)

        assert result.pre_calculate_config["cluster"] == current + RumPrecalculateStorage._build_default_clusters(
            [42, 99, 10], ("session",)
        )


class TestListNodes:
    def test_each_table_uses_its_configured_es_client(self, mocker):
        tables = [
            {"table_name": "shared_view_1", "cluster_id": 10},
            {"table_name": "shared_view_2", "cluster_id": 42},
            {"table_name": "shared_view_3", "cluster_id": 99},
            {"table_name": "shared_session_1", "cluster_id": 99},
        ]
        link = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": tables})
        mocker.patch.object(DataLink, "get_data_link", return_value=link)
        storages = [
            MagicMock(table_id=entry["table_name"], storage_cluster_id=entry["cluster_id"]) for entry in tables[:3]
        ]
        mocker.patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=storages[::-1])

        ring, clients, cluster_ids = RumPrecalculateStorage.list_nodes("view", need_client=True)

        assert cluster_ids == {"10-shared_view_1": 10, "42-shared_view_2": 42, "99-shared_view_3": 99}
        assert set(ring.nodes) == set(cluster_ids)
        for storage in storages:
            assert clients[f"{storage.storage_cluster_id}-{storage.table_id}"] is storage.get_client.return_value

    def test_unavailable_cluster_does_not_shrink_the_ring(self, mocker):
        tables = RumPrecalculateStorage._build_default_clusters([10, 11, 42], ("session",))
        link = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": tables})
        mocker.patch.object(DataLink, "get_data_link", return_value=link)
        create = mocker.patch.object(RumPrecalculateStorage, "create_storage_table")
        assert RumPrecalculateStorage.list_nodes("session", need_client=False) == (None, None, None)
        create.assert_not_called()

    def test_list_nodes_aborts_when_any_table_creation_fails(self):
        cluster_infos = RumPrecalculateStorage._build_default_clusters([10, 42, 99], ("session",))

        def fake_create(storage_id, table_name, table_kind):
            if table_name.endswith("_auto_3"):
                raise RuntimeError("metadata timeout")
            return SimpleNamespace(table_id=table_name, storage_cluster_id=storage_id)

        with (
            patch.object(RumPrecalculateStorage, "fetch_cluster_simple_infos", return_value=cluster_infos),
            patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=[]),
            patch.object(RumPrecalculateStorage, "create_storage_table", side_effect=fake_create),
        ):
            hash_ring, node_mapping, id_mapping = RumPrecalculateStorage.list_nodes(
                table_kind="session", need_client=False
            )

        assert hash_ring is None
        assert node_mapping is None
        assert id_mapping is None

    def test_list_nodes_aborts_when_any_client_fails(self):
        cluster_infos = RumPrecalculateStorage._build_default_clusters([10, 42, 99], ("session",))
        storages = []
        for idx, ci in enumerate(cluster_infos):
            st = MagicMock()
            st.table_id = ci["table_name"]
            st.storage_cluster_id = ci["cluster_id"]
            if idx == 2:
                st.get_client.side_effect = RuntimeError("es unreachable")
            else:
                st.get_client.return_value = object()
            storages.append(st)

        with (
            patch.object(RumPrecalculateStorage, "fetch_cluster_simple_infos", return_value=cluster_infos),
            patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=storages),
        ):
            hash_ring, node_mapping, id_mapping = RumPrecalculateStorage.list_nodes(
                table_kind="session", need_client=True
            )

        assert hash_ring is None
        assert node_mapping is None
        assert id_mapping is None


class TestPrecalculateFieldsUpdate:
    def test_handle_fields_update_reconciles_each_table_on_its_configured_cluster(self):
        table_name = f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_1"
        tables = RumPrecalculateStorage._build_default_clusters([99, 10, 42], ("session",))
        global_datalink = SimpleNamespace(
            bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID,
            pre_calculate_config={"cluster": tables},
        )
        storage = SimpleNamespace(table_id=table_name, storage_cluster_id=10)

        with (
            patch.object(DataLink, "get_data_link", return_value=global_datalink) as lookup,
            patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=[storage]),
            patch(
                "rum.core.discover.precalculation.storage.resource.metadata.query_result_table_source",
                return_value={"field_list": []},
                create=True,
            ) as mock_query_rt,
            patch.object(RumPrecalculateStorage, "create_storage_table") as create,
            patch.object(RumPrecalculateStorage, "update_result_table") as mock_update_rt,
        ):
            RumPrecalculateStorage.handle_fields_update("session")

        lookup.assert_called_once_with(GLOBAL_CONFIG_BK_BIZ_ID)
        assert create.call_args_list == [
            call(10, tables[1]["table_name"], "session"),
            call(42, tables[2]["table_name"], "session"),
        ]
        mock_query_rt.assert_called_once_with(table_id=table_name, bk_tenant_id=DEFAULT_TENANT_ID)
        mock_update_rt.assert_called_once_with(
            table_name=table_name,
            storage_cluster_id=99,
            table_kind="session",
        )

    def test_existing_result_table_repairs_storage_through_metadata(self):
        table_name = f"{RumGlobalTablePrefix.PRECALCULATE_VIEW}_auto_1"
        created_storage = SimpleNamespace(table_id=table_name, storage_cluster_id=10)

        filter_mock = MagicMock()
        filter_mock.first.return_value = None
        filter_mock.exists.return_value = False
        filter_mock.get.return_value = created_storage

        with (
            patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=filter_mock),
            patch.object(RumPrecalculateStorage, "create_data_id", return_value=12345),
            patch(
                "rum.core.discover.precalculation.storage.resource.metadata.create_result_table",
                side_effect=ValueError("结果表已经存在"),
                create=True,
            ) as create,
            patch.object(DataSourceResultTable.objects, "filter") as relation,
            patch.object(RumPrecalculateStorage, "update_result_table") as repair,
            patch("rum.core.discover.precalculation.storage.get_global_user", return_value="admin"),
        ):
            result = RumPrecalculateStorage.create_storage_table(
                storage_id=10,
                table_name=table_name,
                table_kind="view",
            )

        assert result is created_storage
        assert create.call_args.args[0]["bk_tenant_id"] == DEFAULT_TENANT_ID
        assert create.call_args.args[0]["bk_biz_id"] == GLOBAL_CONFIG_BK_BIZ_ID
        relation.assert_called_once_with(bk_tenant_id=DEFAULT_TENANT_ID, table_id=table_name, bk_data_id=12345)
        repair.assert_called_once_with(table_name, 10, "view")

    def test_update_result_table_uses_default_tenant(self):
        table_name = f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_1"
        with (
            patch(
                "rum.core.discover.precalculation.storage.resource.metadata.modify_result_table",
                create=True,
            ) as mock_modify,
            patch("rum.core.discover.precalculation.storage.get_global_user", return_value="tenant_admin") as mock_user,
        ):
            RumPrecalculateStorage.update_result_table(
                table_name=table_name,
                storage_cluster_id=99,
                table_kind="session",
            )

        mock_user.assert_called_once_with(bk_tenant_id=DEFAULT_TENANT_ID)
        payload = mock_modify.call_args.args[0]
        assert payload["bk_tenant_id"] == DEFAULT_TENANT_ID
        assert payload["operator"] == "tenant_admin"
        assert payload["table_id"] == table_name
        assert payload["external_storage"]["elasticsearch"]["index_set"] == table_name
        assert payload["bk_biz_id_alias"] == "bk_biz_id"
        assert payload["time_option"] == {"es_type": "long", "unit": "microsecond"}
        assert payload["option"]["time_field"] == {"name": "min_start_time", "type": "long", "unit": "microsecond"}
        fields = {field["field_name"]: field for field in payload["field_list"]}
        assert "time" not in fields
        assert fields["bk_biz_id"]["option"] == {"es_type": "integer"}
        assert fields["duration"]["option"] == {"es_type": "long", "unit": "microsecond"}
        assert not fields["bk_biz_id"]["is_reserved_check"] and not fields["duration"]["is_reserved_check"]

    @pytest.mark.parametrize(("space_type", "space_id", "expected"), [("bkcc", "17", "17"), ("bksaas", "app", "-8")])
    def test_query_route_filters_shared_table_for_every_space(self, space_type, space_id, expected):
        space = Space(id=8, space_type_id=space_type, space_id=space_id)
        config = normalize_query_router_config(RUM_PRECALCULATE_RESULT_TABLE_OPTION["query_router_config"], "all")
        for is_owner in (False, True):
            assert compose_query_route(config, space, is_owner=is_owner) == {"filters": [{"bk_biz_id": expected}]}

    def test_handle_fields_update_skips_when_effective_schema_and_cluster_match(self):
        table_name = f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_1"
        global_datalink = SimpleNamespace(
            bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID,
            pre_calculate_config={"cluster": [{"table_name": table_name, "cluster_id": 10}]},
        )
        storage = SimpleNamespace(table_id=table_name, storage_cluster_id=10)
        metadata_field_list = [
            {
                "field_name": f["field_name"],
                "type": f["field_type"],
                "tag": f["tag"],
                "option": f.get("option"),
            }
            for f in RumPrecalculateStorage._get_effective_table_schema("session")
        ] + [{"field_name": "time", "option": {"es_type": "long", "unit": "microsecond"}}]

        with (
            patch.object(DataLink, "get_data_link", return_value=global_datalink),
            patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=[storage]),
            patch(
                "rum.core.discover.precalculation.storage.resource.metadata.query_result_table_source",
                return_value={"field_list": metadata_field_list, "option": RUM_PRECALCULATE_RESULT_TABLE_OPTION},
                create=True,
            ),
            patch.object(RumPrecalculateStorage, "update_result_table") as mock_update_rt,
        ):
            RumPrecalculateStorage.handle_fields_update("session")

        mock_update_rt.assert_not_called()

    def test_no_apps_or_global_config_does_not_allocate_storage(self, mocker):
        mocker.patch.object(DataLink, "get_data_link", return_value=None)
        apps = mocker.patch.object(RumApplication.objects, "filter")
        apps.return_value.exists.return_value = False
        create = mocker.patch.object(RumPrecalculateStorage, "_create_default")
        RumPrecalculateStorage.handle_fields_update("session")
        apps.assert_called_once_with(is_enabled=True)
        create.assert_not_called()

    def test_same_table_repaired_once_for_all_businesses(self, mocker):
        table_name = f"{RumGlobalTablePrefix.PRECALCULATE_SESSION}_auto_1"
        link = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": [{"table_name": table_name, "cluster_id": 10}]})
        links = mocker.patch.object(DataLink, "get_data_link", return_value=link)
        apps = mocker.patch.object(RumApplication.objects, "filter")
        lookup = mocker.patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=[])
        create = mocker.patch.object(RumPrecalculateStorage, "create_storage_table")
        RumPrecalculateStorage.handle_fields_update("session")
        apps.assert_not_called()
        links.assert_called_once_with(0)
        lookup.assert_called_once_with(bk_tenant_id=DEFAULT_TENANT_ID, table_id__in=[table_name])
        create.assert_called_once_with(10, table_name, "session")

    def test_existing_apps_bootstrap_once_and_retry_missing_shard(self, mocker):
        mocker.patch.object(RumApplication.objects, "filter").return_value.exists.return_value = True
        tables = RumPrecalculateStorage._build_default_clusters([10], ("view",))
        link = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": tables})
        mocker.patch.object(DataLink, "get_data_link", side_effect=[None, link])
        resolve = mocker.patch.object(RumPrecalculateStorage, "_create_default", return_value=link)
        mocker.patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=[])
        create = mocker.patch.object(
            RumPrecalculateStorage, "create_storage_table", side_effect=[RuntimeError(), None, None]
        )
        RumPrecalculateStorage.handle_fields_update("view")
        resolve.assert_called_once_with("view", None)
        assert create.call_count == 3
        ready = [SimpleNamespace(table_id=entry["table_name"], storage_cluster_id=10) for entry in tables[1:]]
        mocker.patch("rum.core.discover.precalculation.storage.ESStorage.objects.filter", return_value=ready)
        mocker.patch(
            "rum.core.discover.precalculation.storage.resource.metadata.query_result_table_source", create=True
        )
        mocker.patch.object(RumPrecalculateStorage, "_schema_matches", return_value=True)
        create = mocker.patch.object(RumPrecalculateStorage, "create_storage_table")
        RumPrecalculateStorage.handle_fields_update("view")
        create.assert_called_once_with(10, tables[0]["table_name"], "view")
