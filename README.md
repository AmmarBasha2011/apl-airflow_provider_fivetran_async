Last updated: 2026-12-05

# مكتبة airflow_provider_fivetran_async للغة APL

مكتبة fivetran_provider_async للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `fivetran_provider_async`.

## التثبيت

```
عمار مكتبة تحميل airflow_provider_fivetran_async
```

أو من داخل مشروعك:

```apl
استورد fivetran_provider_async
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `fivetran_provider_async`، فلازم تكون متسطبة:

```
pip install airflow-provider-fivetran-async
```

## الكلمات اللي بتضيفها

**47 عنصراً عربياً** (الدوال: 44، الثوابت: 3).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير` | `fivetran_provider_async.triggers.FivetranTrigger` | دالة |
| `فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير_سيرياليز` | `fivetran_provider_async.triggers.FivetranTrigger.serialize` | دالة |
| `فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير_شغّل` | `fivetran_provider_async.triggers.FivetranTrigger.run` | دالة |
| `فيفيتران_بروفيدير_اسينك_جلب_بروفيدير_معلومات` | `fivetran_provider_async.get_provider_info` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور` | `fivetran_provider_async.sensors.FivetranSensor` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_بوك` | `fivetran_provider_async.sensors.FivetranSensor.poke` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_كونيكتور_يد` | `fivetran_provider_async.sensors.FivetranSensor.connector_id` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_هوك` | `fivetran_provider_async.sensors.FivetranSensor.hook` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_يكسيكوت` | `fivetran_provider_async.sensors.FivetranSensor.execute` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_يكسيكوت_كومبليت` | `fivetran_provider_async.sensors.FivetranSensor.execute_complete` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك` | `fivetran_provider_async.hooks.FivetranHook` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك` | `fivetran_provider_async.hooks.FivetranHookAsync` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_آخر_تزامن_اسينك` | `fivetran_provider_async.hooks.FivetranHookAsync.get_last_sync_async` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_تزامن_ستاتوس_اسينك` | `fivetran_provider_async.hooks.FivetranHookAsync.get_sync_status_async` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_كونيكتور_اسينك` | `fivetran_provider_async.hooks.FivetranHookAsync.get_connector_async` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_هل_سينسيد_بعد_تارجيت_وقت_اسينك` | `fivetran_provider_async.hooks.FivetranHookAsync.is_synced_after_target_time_async` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_باوس_اند_ريستارت` | `fivetran_provider_async.hooks.FivetranHook.pause_and_restart` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_بدء_فيفيتران_تزامن` | `fivetran_provider_async.hooks.FivetranHook.start_fivetran_sync` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_بريب_كونيكتور` | `fivetran_provider_async.hooks.FivetranHook.prep_connector` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تشيك_كونيكتور` | `fivetran_provider_async.hooks.FivetranHook.check_connector` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تيست_كونيكتور` | `fivetran_provider_async.hooks.FivetranHook.test_connector` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تيست_كونيكتيون` | `fivetran_provider_async.hooks.FivetranHook.test_connection` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_آخر_تزامن` | `fivetran_provider_async.hooks.FivetranHook.get_last_sync` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_تزامن_ستاتوس` | `fivetran_provider_async.hooks.FivetranHook.get_sync_status` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_جراوبس` | `fivetran_provider_async.hooks.FivetranHook.get_groups` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_ديستيناتيونس` | `fivetran_provider_async.hooks.FivetranHook.get_destinations` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور` | `fivetran_provider_async.hooks.FivetranHook.get_connector` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور_ستشيماس` | `fivetran_provider_async.hooks.FivetranHook.get_connector_schemas` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور_يد` | `fivetran_provider_async.hooks.FivetranHook.get_connector_id` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتورس` | `fivetran_provider_async.hooks.FivetranHook.get_connectors` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_ميتاداتا` | `fivetran_provider_async.hooks.FivetranHook.get_metadata` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_وي_فيلد_بيهافياور` | `fivetran_provider_async.hooks.FivetranHook.get_ui_field_behaviour` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_ضبط_ستشيدول_نوع` | `fivetran_provider_async.hooks.FivetranHook.set_schedule_type` | دالة |
| `فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_هل_سينسيد_بعد_تارجيت_وقت` | `fivetran_provider_async.hooks.FivetranHook.is_synced_after_target_time` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_ريجيستري_لينك` | `fivetran_provider_async.operators.RegistryLink` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_ريجيستري_لينك_جلب_لينك` | `fivetran_provider_async.operators.RegistryLink.get_link` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_ريسينك_وبيراتور` | `fivetran_provider_async.operators.FivetranResyncOperator` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور` | `fivetran_provider_async.operators.FivetranOperator` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_جلب_وبينلينيج_فاسيتس_عند_بدء` | `fivetran_provider_async.operators.FivetranOperator.get_openlineage_facets_on_start` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_جلب_وبينلينيج_فاسيتس_عند_كومبليت` | `fivetran_provider_async.operators.FivetranOperator.get_openlineage_facets_on_complete` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_هوك` | `fivetran_provider_async.operators.FivetranOperator.hook` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_يكسيكوت` | `fivetran_provider_async.operators.FivetranOperator.execute` | دالة |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_يكسيكوت_كومبليت` | `fivetran_provider_async.operators.FivetranOperator.execute_complete` | دالة |
| `فيفيتران_بروفيدير_اسينك_وتيلس_وبيراتور_وتيلس_داتاسيتس` | `fivetran_provider_async.utils.operator_utils.datasets` | دالة |
| `فيفيتران_بروفيدير_اسينك_سينسورس_TYPE_تشيكينج` | `fivetran_provider_async.sensors.TYPE_CHECKING` | ثابت |
| `فيفيتران_بروفيدير_اسينك_هوكس_TYPE_تشيكينج` | `fivetran_provider_async.hooks.TYPE_CHECKING` | ثابت |
| `فيفيتران_بروفيدير_اسينك_وبيراتورس_TYPE_تشيكينج` | `fivetran_provider_async.operators.TYPE_CHECKING` | ثابت |
