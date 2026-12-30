from django.db import migrations, models


def assign_business_tenants(apps, schema_editor):
    database = schema_editor.connection.alias
    links = apps.get_model("rum", "DataLink").objects.using(database).exclude(bk_biz_id=0)
    applications = apps.get_model("rum", "RumApplication").objects.using(database)
    for link in links.iterator():
        tenants = applications.filter(bk_biz_id=link.bk_biz_id).values_list("bk_tenant_id", flat=True).distinct()
        tenant_ids = list(tenants[:2])
        if len(tenant_ids) == 1:
            links.filter(pk=link.pk).update(bk_tenant_id=tenant_ids[0])


class Migration(migrations.Migration):
    dependencies = [("rum", "0002_datalink")]

    operations = [
        migrations.AddField(
            model_name="datalink",
            name="bk_tenant_id",
            field=models.CharField(default="system", max_length=64, verbose_name="租户ID"),
        ),
        migrations.RunPython(assign_business_tenants, migrations.RunPython.noop),
        migrations.AlterUniqueTogether(name="datalink", unique_together={("bk_tenant_id", "bk_biz_id")}),
        migrations.AlterField(
            model_name="datalink", name="bk_biz_id", field=models.IntegerField(verbose_name="业务id")
        ),
    ]
