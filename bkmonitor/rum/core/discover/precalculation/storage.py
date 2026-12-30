"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.

"""

import datetime
import logging
from typing import Any

from django.conf import settings
from django.db import transaction
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _

from apm.core.discover.precalculation.storage import RendezvousHash
from apm.utils.base import rt_id_to_index
from bkmonitor.utils.user import get_global_user
from constants.data_source import DataSourceLabel, DataTypeLabel
from core.drf_resource import resource
from metadata.models import DataSource, DataSourceResultTable, ESStorage
from rum.constants import DATABASE_CONNECTION_NAME
from rum.core.discover.precalculation.constants import (
    RUM_PRECALCULATE_RESULT_TABLE_OPTION,
    RumGlobalTablePrefix,
    RumPrecalculateStorageConfig,
)
from rum.core.handlers.application_helper import RumApplicationHelper, tenant_context
from rum.models import RumApplication
from rum.models.datalink import GLOBAL_CONFIG_BK_BIZ_ID, DataLink

logger = logging.getLogger("rum")


class RumPrecalculateStorage:
    """RUM 预计算存储（session / view 两套）

    使用方式：
        storage = RumPrecalculateStorage(bk_biz_id=2, app_name="my_app", table_kind="session")
        storage.save_index_name         # 写入 alias，例如 write_20260914_rum_global_session_precalculate_auto_1
        storage.origin_index_name       # 原始索引名
        storage.result_table_id         # 完整 RT ID
        storage.storage_cluster_id      # 实际落库的 ES 集群 ID
        storage.save(docs)              # 走 ES bulk API 写入
    """

    DEFAULT_STORAGE_DISPERSED_COUNT = 5
    TABLE_KINDS = ("session", "view")
    MAPPING_SETTINGS = {
        "dynamic_templates": [
            {
                "strings_as_keywords": {
                    "match_mapping_type": "string",
                    "mapping": {"norms": "false", "type": "keyword"},
                }
            }
        ]
    }

    def __init__(
        self,
        bk_biz_id: int,
        app_name: str,
        table_kind: str,
        need_client: bool = True,
        bk_tenant_id: str | None = None,
    ):
        if table_kind not in self.TABLE_KINDS:
            raise ValueError(_("RUM 预计算 table_kind 必须是 session 或 view，收到: {}").format(table_kind))
        self.bk_biz_id = bk_biz_id
        self.app_name = app_name
        self.table_kind = table_kind
        self.bk_tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)

        self.hash_ring, self.node_mapping, self.id_mapping = self.list_nodes(
            bk_biz_id, table_kind, need_client, bk_tenant_id=self.bk_tenant_id
        )
        (
            self.search_index_name,
            self.save_index_name,
            self.client,
            self.storage_cluster_id,
            self.origin_index_name,
            self.result_table_id,
        ) = self.select_and_get_storage_client()
        self.is_valid = self.storage_cluster_id is not None

    @classmethod
    def ensure_for_application(cls, application: RumApplication) -> None:
        with tenant_context(application.bk_tenant_id):
            for table_kind in cls.TABLE_KINDS:
                try:
                    cls.list_nodes(application.bk_biz_id, table_kind, False, bk_tenant_id=application.bk_tenant_id)
                except Exception:
                    logger.exception("[RumPrecalculateStorage] 初始化 %s 失败，app=%s", table_kind, application.pk)

    @classmethod
    def _has_table_kind_config(cls, datalink: DataLink | None, table_kind: str) -> bool:
        if not datalink or not datalink.pre_calculate_config:
            return False
        cluster_infos = datalink.pre_calculate_config.get("cluster") or []
        return any(table_kind in ci.get("table_name", "") for ci in cluster_infos)

    @classmethod
    def _get_effective_table_schema(cls, table_kind: str) -> list[dict[str, Any]]:
        """Metadata 自动注册 time，其他内置字段保留预计算协议的指定映射。"""
        fields = RumPrecalculateStorageConfig.get_table_schema(table_kind)
        for field in fields:
            if field["field_name"] in {"bk_biz_id", "duration"}:
                field["is_reserved_check"] = False
        return [field for field in fields if field["field_name"] != "time"]

    @classmethod
    def _build_default_clusters(
        cls, storage_id: int, table_kinds: tuple[str, ...], scope: int = GLOBAL_CONFIG_BK_BIZ_ID
    ) -> list[dict[str, Any]]:
        clusters: list[dict[str, Any]] = []
        for kind in table_kinds:
            table_prefix = (
                RumGlobalTablePrefix.PRECALCULATE_SESSION
                if kind == "session"
                else RumGlobalTablePrefix.PRECALCULATE_VIEW
            )
            if scope != GLOBAL_CONFIG_BK_BIZ_ID:
                table_prefix += f"_biz_{scope}" if scope > 0 else f"_space_{-scope}"
            for index in range(cls.DEFAULT_STORAGE_DISPERSED_COUNT):
                clusters.append(
                    {
                        "cluster_id": storage_id,
                        "table_name": f"{table_prefix}_auto_{index + 1}",
                    }
                )
        return clusters

    @classmethod
    def get_route_key(cls, bk_biz_id: int, app_name: str) -> str:
        """RUM 没有共享 trace data_id 概念，直接按 (bk_biz_id, app_name) 路由。"""
        return f"{bk_biz_id}:{app_name}"

    def select_and_get_storage_client(self):
        if not self.hash_ring:
            return None, None, None, None, None, None

        node: str = self.hash_ring.select_node(self.get_route_key(self.bk_biz_id, self.app_name))
        result_table_id: str = node.split("-", 1)[-1]
        origin_index_name: str = rt_id_to_index(result_table_id)

        return (
            f"{origin_index_name}*",
            self.get_index_write_alias(origin_index_name),
            self.node_mapping[node],
            self.id_mapping[node],
            origin_index_name,
            result_table_id,
        )

    @classmethod
    def get_datalink_or_none(cls, bk_biz_id: int, table_kind: str, bk_tenant_id: str | None = None) -> DataLink | None:
        if table_kind not in cls.TABLE_KINDS:
            raise ValueError(_("table_kind 必须是 session 或 view"))
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        links = DataLink.get_data_links(bk_biz_id, tenant_id)
        for link in links:
            if cls._has_table_kind_config(link, table_kind):
                return link
        target = next((link for link in links if link.elasticsearch_cluster_id or link.pre_calculate_config), None)
        return cls._create_default(bk_biz_id, table_kind, target, tenant_id)

    @classmethod
    def fetch_cluster_simple_infos(
        cls, bk_biz_id: int, table_kind: str, bk_tenant_id: str | None = None
    ) -> list[dict[str, Any]]:
        """业务下所有 RUM 预计算分表的 (table_name, cluster_id) 列表。"""
        datalink = cls.get_datalink_or_none(bk_biz_id, table_kind, bk_tenant_id)
        if not datalink:
            return []
        cluster_infos: list[dict[str, Any]] = datalink.pre_calculate_config.get("cluster") or []
        if not cluster_infos:
            logger.warning("[RumPrecalculateStorage] empty pre_calculate clusters, bk_biz_id -> %s", bk_biz_id)
            return []
        return [
            {"table_name": ci["table_name"], "cluster_id": ci["cluster_id"]}
            for ci in cluster_infos
            if table_kind in ci["table_name"]
        ]

    @classmethod
    def fetch_result_table_ids(cls, bk_biz_id: int, table_kind: str, bk_tenant_id: str | None = None) -> list[str]:
        return [info["table_name"] for info in cls.fetch_cluster_simple_infos(bk_biz_id, table_kind, bk_tenant_id)]

    @classmethod
    def list_nodes(cls, bk_biz_id: int, table_kind: str, need_client: bool, bk_tenant_id: str | None = None):
        """构造 hash_ring + node/cluster mapping。"""
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        cluster_infos = cls.fetch_cluster_simple_infos(bk_biz_id, table_kind, tenant_id)
        if not cluster_infos:
            return None, None, None

        table_ids: list[str] = [ci["table_name"] for ci in cluster_infos]
        cluster_ids = {info["cluster_id"] for info in cluster_infos}
        valid_ids = RumApplicationHelper.es_clusters(tenant_id).values_list("cluster_id", flat=True)
        if not cluster_ids.issubset(valid_ids) or len(set(table_ids)) != len(table_ids):
            logger.error("[RumPrecalculateStorage] invalid storage configuration: %s %s", tenant_id, table_kind)
            return None, None, None
        table_storage_mapping = {
            _storage.table_id: _storage
            for _storage in ESStorage.objects.filter(table_id__in=table_ids, bk_tenant_id=tenant_id)
        }

        nodes: list[str] = []
        id_mapping: dict[str, int] = {}
        node_mapping: dict[str, Any] = {}
        has_error = False

        for ci in cluster_infos:
            table_name: str = ci["table_name"]
            cluster_id: int = ci["cluster_id"]
            key: str = f"{cluster_id}-{table_name}"

            if table_name not in table_storage_mapping:
                try:
                    storage = cls.create_storage_table(
                        bk_biz_id=bk_biz_id,
                        storage_id=cluster_id,
                        table_name=table_name,
                        table_kind=table_kind,
                        bk_tenant_id=tenant_id,
                    )
                except Exception as e:  # noqa: BLE001
                    logger.exception(
                        "[RumPrecalculateStorage] create storage table failed, table_name -> %s, cluster_id -> %s, error: %s",
                        table_name,
                        cluster_id,
                        e,
                    )
                    has_error = True
                    continue
            else:
                storage = table_storage_mapping[table_name]

            if storage.storage_cluster_id != cluster_id:
                logger.warning("[RumPrecalculateStorage] 等待巡检切换集群 tenant=%s table=%s", tenant_id, table_name)
                return None, None, None

            if need_client:
                try:
                    client = storage.get_client()
                except Exception as e:  # noqa: BLE001
                    logger.exception(
                        "[RumPrecalculateStorage] get storage client failed, storage_cluster_id -> %s, error: %s",
                        storage.storage_cluster_id,
                        e,
                    )
                    has_error = True
                    continue
            else:
                client = None

            nodes.append(key)
            node_mapping[key] = client
            id_mapping[key] = storage.storage_cluster_id

        if has_error or not nodes or not node_mapping or not id_mapping:
            logger.error(
                "[RumPrecalculateStorage] incomplete storage nodes(bk_biz_id: %s, table_kind: %s, ready: %d/%d), "
                "abort building hash ring to avoid routing drift",
                bk_biz_id,
                table_kind,
                len(nodes),
                len(cluster_infos),
            )
            return None, None, None

        return RendezvousHash(nodes), node_mapping, id_mapping

    @classmethod
    def _create_default(
        cls, bk_biz_id: int, table_kind: str, datalink: DataLink | None, tenant_id: str
    ) -> DataLink | None:
        """当预计算配置不存在或缺失对应 table_kind 时，基于默认存储初始化配置。"""
        default_storage_id = RumApplicationHelper.get_default_cluster_id(bk_biz_id, bk_tenant_id=tenant_id)
        if not default_storage_id:
            logger.warning("[PreCalculate] not found default storage, skip create config")
            return None

        if datalink is None:
            default_config = {"cluster": cls._build_default_clusters(default_storage_id, cls.TABLE_KINDS)}
            datalink = DataLink.create_global(bk_tenant_id=tenant_id, pre_calculate_config=default_config)
            if cls._has_table_kind_config(datalink, table_kind):
                return datalink

        with transaction.atomic(using=DATABASE_CONNECTION_NAME):
            locked_datalink = DataLink.objects.select_for_update().get(pk=datalink.pk, bk_tenant_id=tenant_id)
            if cls._has_table_kind_config(locked_datalink, table_kind):
                return locked_datalink
            current_config = dict(locked_datalink.pre_calculate_config or {})
            current_clusters = list(current_config.get("cluster") or [])
            new_items = cls._build_default_clusters(default_storage_id, (table_kind,), locked_datalink.bk_biz_id)
            locked_datalink.pre_calculate_config = {**current_config, "cluster": current_clusters + new_items}
            locked_datalink.save(update_fields=["pre_calculate_config"])
            return locked_datalink

    @classmethod
    def create_data_id(cls, bk_biz_id: int, table_name: str, bk_tenant_id: str | None = None):
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        sources = DataSource.objects.filter(data_name=table_name, bk_tenant_id=tenant_id)
        existing = sources.first()
        if existing:
            logger.info("[RumPrecalculateStorage] dataId already exists -> %s", existing.bk_data_id)
            return existing.bk_data_id

        try:
            instance = resource.metadata.create_data_id(
                {
                    "bk_tenant_id": tenant_id,
                    "bk_biz_id": bk_biz_id,
                    "data_name": table_name,
                    "operator": get_global_user(bk_tenant_id=tenant_id),
                    "data_description": "rum_precalculate",
                    "etl_config": "bk_flat_batch",
                    "type_label": DataTypeLabel.LOG,
                    "source_label": DataSourceLabel.BK_MONITOR_COLLECTOR,
                    "option": {
                        "encoding": "UTF-8",
                        "is_log_data": True,
                        "allow_metrics_missing": True,
                    },
                }
            )
            return instance["bk_data_id"]
        except ValueError:
            existing = sources.first()
            if not existing:
                raise
            return existing.bk_data_id

    @classmethod
    def _storage_config(cls, table_name: str, cluster_id: int) -> dict:
        return {
            "cluster_id": cluster_id,
            "storage_cluster_id": cluster_id,
            "index_set": rt_id_to_index(table_name),
            "slice_size": settings.RUM_APP_DEFAULT_ES_SLICE_LIMIT,
            "retention": settings.RUM_APP_DEFAULT_ES_RETENTION,
            "slice_gap": 60 * 24,
            "date_format": "%Y%m%d",
            "mapping_settings": cls.MAPPING_SETTINGS,
            "index_settings": {
                "number_of_shards": settings.RUM_APP_DEFAULT_ES_SHARDS,
                "number_of_replicas": settings.RUM_APP_DEFAULT_ES_REPLICAS,
            },
        }

    @classmethod
    def _table_params(cls, table_name: str, table_kind: str, tenant_id: str) -> dict:
        return {
            "table_id": table_name,
            "bk_tenant_id": tenant_id,
            "operator": get_global_user(bk_tenant_id=tenant_id),
            "bk_biz_id_alias": "bk_biz_id",
            "label": "application_check",
            "field_list": cls._get_effective_table_schema(table_kind),
            "is_time_field_only": True,
            "option": RUM_PRECALCULATE_RESULT_TABLE_OPTION,
            "time_option": RumPrecalculateStorageConfig.OPT_LONG_US,
        }

    @classmethod
    def create_storage_table(
        cls,
        bk_biz_id: int,
        storage_id: int,
        table_name: str,
        table_kind: str,
        bk_tenant_id: str | None = None,
    ):
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        storages = ESStorage.objects.filter(table_id=table_name, bk_tenant_id=tenant_id)
        existing_storage = storages.first()
        if existing_storage:
            logger.info("[RumPrecalculateStorage] storage table already exists -> %s", table_name)
            return existing_storage

        bk_data_id = cls.create_data_id(bk_biz_id=bk_biz_id, table_name=table_name, bk_tenant_id=tenant_id)
        try:
            resource.metadata.create_result_table(
                {
                    **cls._table_params(table_name, table_kind, tenant_id),
                    "bk_data_id": bk_data_id,
                    "is_enable": True,
                    "table_name_zh": f"RUM预计算结果表: {table_name}",
                    "is_custom_table": True,
                    "schema_type": "free",
                    "default_storage": "elasticsearch",
                    "default_storage_config": cls._storage_config(table_name, storage_id),
                }
            )
        except ValueError:
            if not DataSourceResultTable.objects.filter(
                bk_tenant_id=tenant_id, table_id=table_name, bk_data_id=bk_data_id
            ).exists():
                raise
            if not storages.exists():
                cls.update_result_table(table_name, storage_id, table_kind, bk_tenant_id=tenant_id)
        return storages.get()

    @cached_property
    def helpers(self):
        """不同 ES 版本的 bulk helpers（沿用 APM 的实现，未显式 import 复用 helpers_common）。"""
        if not self.client:
            return None

        from elasticsearch import helpers as helpers_common
        from elasticsearch5 import helpers as helpers_5
        from elasticsearch6 import helpers as helpers_6

        version = self.client.info().get("version", {}).get("number", "")
        if version.startswith("6."):
            return helpers_6
        if version.startswith("5."):
            return helpers_5
        return helpers_common

    def save(self, data):
        if not self.client:
            logger.warning(
                "[RumPrecalculateStorage] %s:%s storage not ready, skip",
                self.bk_biz_id,
                self.app_name,
            )
            return
        self.helpers.bulk(self.client, data, index=self.save_index_name)
        logger.info("[RumPrecalculateStorage] save %d docs success", len(data))

    @classmethod
    def get_index_write_alias(cls, index_name: str) -> str:
        return f"write_{datetime.datetime.now().strftime('%Y%m%d')}_{index_name}"

    @classmethod
    def _configured_links(cls, table_kind: str):
        """按业务去重，为存量应用和初始化失败的应用补齐缺少的配置。"""
        links = {(link.bk_tenant_id, link.bk_biz_id): link for link in DataLink.objects.all()}
        businesses = RumApplication.objects.filter(is_enabled=True).values_list("bk_tenant_id", "bk_biz_id").distinct()
        for tenant_id, biz_id in businesses:
            try:
                if cls._has_table_kind_config(links.get((tenant_id, biz_id)), table_kind):
                    continue
                if cls._has_table_kind_config(links.get((tenant_id, GLOBAL_CONFIG_BK_BIZ_ID)), table_kind):
                    continue
                link = cls.get_datalink_or_none(biz_id, table_kind, tenant_id)
                if link:
                    links[tenant_id, link.bk_biz_id] = link
            except Exception:
                logger.exception("[RumPrecalculateStorage] 补齐配置失败 tenant=%s biz=%s", tenant_id, biz_id)
        return links.values()

    @classmethod
    def _targets(cls, table_kind: str) -> dict[str, dict[str, tuple[int, int]]]:
        """同一租户的同名表仅巡检一次，集群配置冲突时不自动切群。"""
        targets: dict[str, dict[str, tuple[int, int]]] = {}
        conflicts = set()
        for link in cls._configured_links(table_kind):
            tenant_id = link.bk_tenant_id
            tables = targets.setdefault(tenant_id, {})
            try:
                for entry in (link.pre_calculate_config or {}).get("cluster") or []:
                    table_name = entry["table_name"]
                    if table_kind not in table_name or (tenant_id, table_name) in conflicts:
                        continue
                    cluster_id = entry["cluster_id"]
                    if table_name in tables and tables[table_name][1] != cluster_id:
                        conflicts.add((tenant_id, table_name))
                        del tables[table_name]
                        logger.error("[RumPrecalculateStorage] 分表配置冲突 tenant=%s table=%s", tenant_id, table_name)
                        continue
                    tables[table_name] = (link.bk_biz_id, cluster_id)
            except (AttributeError, KeyError, TypeError):
                logger.exception("[RumPrecalculateStorage] 无效配置 tenant=%s biz=%s", tenant_id, link.bk_biz_id)
        return targets

    @classmethod
    def _schema_matches(cls, info: dict, table_kind: str) -> bool:
        fields = {field["field_name"]: field for field in info["field_list"]}
        time_field = fields.pop("time", {})
        if time_field.get("option") != RumPrecalculateStorageConfig.OPT_LONG_US:
            return False
        options = info.get("option") or {}
        if any(options.get(key) != value for key, value in RUM_PRECALCULATE_RESULT_TABLE_OPTION.items()):
            return False
        return {name: (field["type"], field["tag"], field.get("option")) for name, field in fields.items()} == {
            field["field_name"]: (field["field_type"], field["tag"], field["option"])
            for field in cls._get_effective_table_schema(table_kind)
        }

    @classmethod
    def handle_fields_update(cls, table_kind: str):
        if table_kind not in cls.TABLE_KINDS:
            raise ValueError(_("table_kind 必须是 session 或 view"))
        for tenant_id, tables in cls._targets(table_kind).items():
            if not tables:
                continue
            try:
                with tenant_context(tenant_id):
                    cls._reconcile_tables(tenant_id, table_kind, tables)
            except Exception:
                logger.exception("[RumPrecalculateStorage] 巡检失败 tenant=%s kind=%s", tenant_id, table_kind)

    @classmethod
    def _reconcile_tables(cls, tenant_id: str, table_kind: str, tables: dict[str, tuple[int, int]]) -> None:
        valid_ids = set(RumApplicationHelper.es_clusters(tenant_id).values_list("cluster_id", flat=True))
        storages = {
            storage.table_id: storage
            for storage in ESStorage.objects.filter(bk_tenant_id=tenant_id, table_id__in=list(tables))
        }
        for table_name, (biz_id, cluster_id) in tables.items():
            try:
                if cluster_id not in valid_ids:
                    raise ValueError(f"当前租户不存在 ES 集群 {cluster_id}")
                storage = storages.get(table_name)
                if not storage:
                    cls.create_storage_table(biz_id, cluster_id, table_name, table_kind, bk_tenant_id=tenant_id)
                    continue
                info = resource.metadata.query_result_table_source(table_id=table_name, bk_tenant_id=tenant_id)
                if storage.storage_cluster_id != cluster_id or not cls._schema_matches(info, table_kind):
                    cls.update_result_table(
                        table_name=table_name,
                        storage_cluster_id=cluster_id,
                        table_kind=table_kind,
                        bk_tenant_id=tenant_id,
                    )
            except Exception:
                logger.exception("[RumPrecalculateStorage] 巡检分表失败 tenant=%s table=%s", tenant_id, table_name)

    @classmethod
    def update_result_table(
        cls,
        table_name: str,
        storage_cluster_id: int,
        table_kind: str,
        bk_tenant_id: str,
    ):
        resource.metadata.modify_result_table(
            {
                **cls._table_params(table_name, table_kind, bk_tenant_id),
                "external_storage": {"elasticsearch": cls._storage_config(table_name, storage_cluster_id)},
            }
        )
        logger.info("[RumPrecalculateStorage] update result table %s (tenant=%s) success", table_name, bk_tenant_id)
