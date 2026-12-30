"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.
"""

from contextlib import contextmanager

from django.conf import settings

from bkmonitor.utils.tenant import get_local_tenant_id, set_local_tenant_id
from metadata.models import ClusterInfo
from rum.models.datalink import DataLink


@contextmanager
def tenant_context(tenant_id: str):
    previous = get_local_tenant_id()
    try:
        set_local_tenant_id(tenant_id)
        yield
    finally:
        set_local_tenant_id(previous)


class RumApplicationHelper:
    """
    RUM 应用辅助类，提供默认集群/存储配置的获取逻辑。
    """

    DEFAULT_CLUSTER_TYPE = ClusterInfo.TYPE_ES
    DEFAULT_CLUSTER_NAME = ClusterInfo.DEFAULT_REGISTERED_SYSTEM
    DEFAULT_APPLICATION_NAME = "default_rum_app"

    @classmethod
    def es_clusters(cls, bk_tenant_id: str):
        return ClusterInfo.objects.filter(bk_tenant_id=bk_tenant_id, cluster_type=cls.DEFAULT_CLUSTER_TYPE)

    @classmethod
    def get_default_cluster_id(cls, bk_biz_id, app_name=None, *, bk_tenant_id=None):
        """按业务、租户、兼容配置、租户默认集群的顺序选择 ES。"""
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        links = DataLink.get_data_links(bk_biz_id, tenant_id)
        candidates = [link.elasticsearch_cluster_id for link in links]
        candidates.append(settings.RUM_ELASTICSEARCH_CLUSTER_ID)
        clusters = cls.es_clusters(tenant_id).order_by("-is_default_cluster", "cluster_id")
        registered = dict(clusters.values_list("cluster_id", "registered_system"))
        for cluster_id in candidates:
            if cluster_id in registered:
                return cluster_id
        return next((key for key, system in registered.items() if system == cls.DEFAULT_CLUSTER_NAME), None)

    @classmethod
    def resolve_app_cluster(cls, bk_biz_id: int, tenant_id: str | None = None, cluster_id: int | None = None) -> int:
        """显式指定的集群必须有效；默认配置不适用于当前租户时回退到 DataLink。"""
        tenant_id = DataLink.resolve_tenant_id(bk_biz_id, tenant_id)
        if cluster_id and cluster_id != -1:
            if not cls.es_clusters(tenant_id).filter(cluster_id=cluster_id).exists():
                raise ValueError(f"RUM ES 集群不可用，tenant={tenant_id}, cluster_id={cluster_id}")
            return cluster_id
        es_storage_cluster = settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER
        if (
            not es_storage_cluster
            or es_storage_cluster == -1
            or not cls.es_clusters(tenant_id).filter(cluster_id=es_storage_cluster).exists()
        ):
            es_storage_cluster = cls.get_default_cluster_id(bk_biz_id, bk_tenant_id=tenant_id)
        if not es_storage_cluster:
            raise ValueError(f"RUM 未找到可用的 ES 集群，tenant={tenant_id}, bk_biz_id={bk_biz_id}")
        return es_storage_cluster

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
