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
from django.db import models

from bkmonitor.utils.db import JsonField
from bkmonitor.utils.tenant import bk_biz_id_to_bk_tenant_id
from constants.common import DEFAULT_TENANT_ID

GLOBAL_CONFIG_BK_BIZ_ID = 0


class DataLink(models.Model):
    """
    数据链路配置
    预计算数据存储配置数据格式: (可以将预计算数据存储不同集群中)
    {
        "cluster": [
            {
                "cluster_id": 1,
                "table_name": "xx"
            },
            {
                "cluster_id": 2,
                "table_name": "xx"
            }
        ]
    }
    """

    bk_tenant_id = models.CharField("租户ID", max_length=64, default=DEFAULT_TENANT_ID)
    bk_biz_id = models.IntegerField("业务id")
    kafka_cluster_id = models.IntegerField("kafka集群id", null=True)
    elasticsearch_cluster_id = models.IntegerField(
        "默认ES集群ID(在快速创建应用、创建默认预计算集群时会用到)", null=True
    )
    pre_calculate_config = JsonField("RUM 预计算数据存储配置", null=True)

    class Meta:
        unique_together = (("bk_tenant_id", "bk_biz_id"),)

    @staticmethod
    def resolve_tenant_id(bk_biz_id: int, bk_tenant_id: str | None = None) -> str:
        if bk_tenant_id:
            return bk_tenant_id
        if bk_biz_id != GLOBAL_CONFIG_BK_BIZ_ID:
            return bk_biz_id_to_bk_tenant_id(bk_biz_id)
        if settings.ENABLE_MULTI_TENANT_MODE:
            raise ValueError("租户默认配置必须指定 bk_tenant_id")
        return DEFAULT_TENANT_ID

    @classmethod
    def get_data_links(cls, bk_biz_id: int, bk_tenant_id: str) -> list["DataLink"]:
        """按业务、租户默认的顺序返回配置，允许 ES 与预计算分别回退。"""
        scopes = [bk_biz_id] if bk_biz_id == GLOBAL_CONFIG_BK_BIZ_ID else [bk_biz_id, GLOBAL_CONFIG_BK_BIZ_ID]
        links = {link.bk_biz_id: link for link in cls.objects.filter(bk_tenant_id=bk_tenant_id, bk_biz_id__in=scopes)}
        return [links[scope] for scope in scopes if scope in links]

    @classmethod
    def get_data_link(cls, bk_biz_id: int, bk_tenant_id: str | None = None):
        tenant_id = cls.resolve_tenant_id(bk_biz_id, bk_tenant_id)
        return next(iter(cls.get_data_links(bk_biz_id, tenant_id)), None)

    @classmethod
    def create_global(cls, bk_tenant_id: str, **kwargs):
        data_link, _ = cls.objects.get_or_create(
            bk_tenant_id=bk_tenant_id, bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID, defaults=kwargs
        )
        return data_link

    def to_json(self):
        return {
            "elasticsearch_cluster_id": self.elasticsearch_cluster_id,
        }
