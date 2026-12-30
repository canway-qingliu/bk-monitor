"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.
"""

from django.conf import settings

from bkmonitor.utils.tenant import bk_biz_id_to_bk_tenant_id
from constants.common import DEFAULT_TENANT_ID
from core.drf_resource import resource
from rum.models.datalink import GLOBAL_CONFIG_BK_BIZ_ID, DataLink


class RumApplicationHelper:
    """
    RUM 应用辅助类，提供默认集群/存储配置的获取逻辑。
    """

    DEFAULT_CLUSTER_TYPE = "elasticsearch"
    DEFAULT_CLUSTER_NAME = "_default"
    DEFAULT_APPLICATION_NAME = "default_rum_app"

    @classmethod
    def get_default_cluster_id(cls, bk_biz_id, app_name=None):
        """先取 DataLink，再回退到 RUM 兼容配置和 Metadata 默认集群。"""
        datalink = DataLink.get_data_link(bk_biz_id)
        if datalink and (datalink.elasticsearch_cluster_id or 0) > 0:
            return datalink.elasticsearch_cluster_id
        if (settings.RUM_ELASTICSEARCH_CLUSTER_ID or 0) > 0:
            return settings.RUM_ELASTICSEARCH_CLUSTER_ID

        tenant_id = DEFAULT_TENANT_ID if bk_biz_id == GLOBAL_CONFIG_BK_BIZ_ID else bk_biz_id_to_bk_tenant_id(bk_biz_id)
        clusters = resource.metadata.query_cluster_info(
            bk_tenant_id=tenant_id,
            cluster_type=cls.DEFAULT_CLUSTER_TYPE,
            registered_system=settings.APP_CODE,
        )
        return next(
            (
                cluster["cluster_config"]["cluster_id"]
                for cluster in clusters
                if cluster.get("cluster_config", {}).get("registered_system") == cls.DEFAULT_CLUSTER_NAME
            ),
            None,
        )

    @classmethod
    def resolve_app_cluster(cls, bk_biz_id: int, cluster_id: int | None = None) -> int:
        for candidate in (cluster_id, settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER):
            if candidate and candidate > 0:
                return candidate
        cluster_id = cls.get_default_cluster_id(bk_biz_id)
        if not cluster_id:
            raise ValueError(f"RUM 未找到可用的 ES 集群，bk_biz_id={bk_biz_id}")
        return cluster_id

    @classmethod
    def get_default_storage_config(cls, bk_biz_id, app_name=None):
        return {
            "es_storage_cluster": cls.resolve_app_cluster(bk_biz_id),
            "es_retention": settings.RUM_APP_DEFAULT_ES_RETENTION,
            "es_number_of_replicas": settings.RUM_APP_DEFAULT_ES_REPLICAS,
            "es_shards": settings.RUM_APP_DEFAULT_ES_SHARDS,
            "es_slice_size": settings.RUM_APP_DEFAULT_ES_SLICE_LIMIT,
        }

    @classmethod
    def create_default_application(cls, bk_biz_id):
        """创建默认应用"""
        from rum.models import RumApplication

        application = RumApplication.objects.filter(bk_biz_id=bk_biz_id, app_name=cls.DEFAULT_APPLICATION_NAME).first()
        if application:
            return application

        from rum.resources import CreateApplicationResource

        CreateApplicationResource()(bk_biz_id=bk_biz_id, app_name=cls.DEFAULT_APPLICATION_NAME)
        return RumApplication.objects.filter(bk_biz_id=bk_biz_id, app_name=cls.DEFAULT_APPLICATION_NAME).first()
