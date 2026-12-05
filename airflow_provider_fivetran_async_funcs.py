"""مولّد تلقائياً — مكتبة airflow_provider_fivetran_async لـ APL.

مكتبة fivetran_provider_async للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية fivetran_provider_async، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIRFLOW_PROVIDER_FIVETRAN_ASYNC_FUNCS = {
    "فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير": "fivetran_provider_async.triggers.FivetranTrigger",
    "فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير_سيرياليز": "fivetran_provider_async.triggers.FivetranTrigger.serialize",
    "فيفيتران_بروفيدير_اسينك_تريجيرس_فيفيتران_تريجير_شغّل": "fivetran_provider_async.triggers.FivetranTrigger.run",
    "فيفيتران_بروفيدير_اسينك_جلب_بروفيدير_معلومات": "fivetran_provider_async.get_provider_info",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور": "fivetran_provider_async.sensors.FivetranSensor",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_بوك": "fivetran_provider_async.sensors.FivetranSensor.poke",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_كونيكتور_يد": "fivetran_provider_async.sensors.FivetranSensor.connector_id",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_هوك": "fivetran_provider_async.sensors.FivetranSensor.hook",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_يكسيكوت": "fivetran_provider_async.sensors.FivetranSensor.execute",
    "فيفيتران_بروفيدير_اسينك_سينسورس_فيفيتران_سينسور_يكسيكوت_كومبليت": "fivetran_provider_async.sensors.FivetranSensor.execute_complete",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك": "fivetran_provider_async.hooks.FivetranHook",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك": "fivetran_provider_async.hooks.FivetranHookAsync",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_آخر_تزامن_اسينك": "fivetran_provider_async.hooks.FivetranHookAsync.get_last_sync_async",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_تزامن_ستاتوس_اسينك": "fivetran_provider_async.hooks.FivetranHookAsync.get_sync_status_async",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_جلب_كونيكتور_اسينك": "fivetran_provider_async.hooks.FivetranHookAsync.get_connector_async",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_اسينك_هل_سينسيد_بعد_تارجيت_وقت_اسينك": "fivetran_provider_async.hooks.FivetranHookAsync.is_synced_after_target_time_async",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_باوس_اند_ريستارت": "fivetran_provider_async.hooks.FivetranHook.pause_and_restart",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_بدء_فيفيتران_تزامن": "fivetran_provider_async.hooks.FivetranHook.start_fivetran_sync",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_بريب_كونيكتور": "fivetran_provider_async.hooks.FivetranHook.prep_connector",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تشيك_كونيكتور": "fivetran_provider_async.hooks.FivetranHook.check_connector",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تيست_كونيكتور": "fivetran_provider_async.hooks.FivetranHook.test_connector",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_تيست_كونيكتيون": "fivetran_provider_async.hooks.FivetranHook.test_connection",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_آخر_تزامن": "fivetran_provider_async.hooks.FivetranHook.get_last_sync",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_تزامن_ستاتوس": "fivetran_provider_async.hooks.FivetranHook.get_sync_status",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_جراوبس": "fivetran_provider_async.hooks.FivetranHook.get_groups",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_ديستيناتيونس": "fivetran_provider_async.hooks.FivetranHook.get_destinations",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور": "fivetran_provider_async.hooks.FivetranHook.get_connector",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور_ستشيماس": "fivetran_provider_async.hooks.FivetranHook.get_connector_schemas",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتور_يد": "fivetran_provider_async.hooks.FivetranHook.get_connector_id",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_كونيكتورس": "fivetran_provider_async.hooks.FivetranHook.get_connectors",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_ميتاداتا": "fivetran_provider_async.hooks.FivetranHook.get_metadata",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_جلب_وي_فيلد_بيهافياور": "fivetran_provider_async.hooks.FivetranHook.get_ui_field_behaviour",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_ضبط_ستشيدول_نوع": "fivetran_provider_async.hooks.FivetranHook.set_schedule_type",
    "فيفيتران_بروفيدير_اسينك_هوكس_فيفيتران_هوك_هل_سينسيد_بعد_تارجيت_وقت": "fivetran_provider_async.hooks.FivetranHook.is_synced_after_target_time",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_ريجيستري_لينك": "fivetran_provider_async.operators.RegistryLink",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_ريجيستري_لينك_جلب_لينك": "fivetran_provider_async.operators.RegistryLink.get_link",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_ريسينك_وبيراتور": "fivetran_provider_async.operators.FivetranResyncOperator",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور": "fivetran_provider_async.operators.FivetranOperator",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_جلب_وبينلينيج_فاسيتس_عند_بدء": "fivetran_provider_async.operators.FivetranOperator.get_openlineage_facets_on_start",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_جلب_وبينلينيج_فاسيتس_عند_كومبليت": "fivetran_provider_async.operators.FivetranOperator.get_openlineage_facets_on_complete",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_هوك": "fivetran_provider_async.operators.FivetranOperator.hook",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_يكسيكوت": "fivetran_provider_async.operators.FivetranOperator.execute",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_فيفيتران_وبيراتور_يكسيكوت_كومبليت": "fivetran_provider_async.operators.FivetranOperator.execute_complete",
    "فيفيتران_بروفيدير_اسينك_وتيلس_وبيراتور_وتيلس_داتاسيتس": "fivetran_provider_async.utils.operator_utils.datasets",
}

AIRFLOW_PROVIDER_FIVETRAN_ASYNC_CONSTS = {
    "فيفيتران_بروفيدير_اسينك_سينسورس_TYPE_تشيكينج": "fivetran_provider_async.sensors.TYPE_CHECKING",
    "فيفيتران_بروفيدير_اسينك_هوكس_TYPE_تشيكينج": "fivetran_provider_async.hooks.TYPE_CHECKING",
    "فيفيتران_بروفيدير_اسينك_وبيراتورس_TYPE_تشيكينج": "fivetran_provider_async.operators.TYPE_CHECKING",
}

IMPORT_MODULES = ['fivetran_provider_async', 'fivetran_provider_async.hooks', 'fivetran_provider_async.operators', 'fivetran_provider_async.sensors', 'fivetran_provider_async.triggers', 'fivetran_provider_async.utils.operator_utils']
IMPORT_CHECK = r"(?<![\w.])(?:fivetran_provider_async)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIRFLOW_PROVIDER_FIVETRAN_ASYNC_HELP = [
    "# airflow_provider_fivetran_async - مكتبة fivetran_provider_async للغة APL",
]

_AIRFLOW_PROVIDER_FIVETRAN_ASYNC_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _airflow_provider_fivetran_async_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIRFLOW_PROVIDER_FIVETRAN_ASYNC_CONSTS:
        return AIRFLOW_PROVIDER_FIVETRAN_ASYNC_CONSTS[word]
    if word in AIRFLOW_PROVIDER_FIVETRAN_ASYNC_FUNCS:
        return AIRFLOW_PROVIDER_FIVETRAN_ASYNC_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIRFLOW_PROVIDER_FIVETRAN_ASYNC_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIRFLOW_PROVIDER_FIVETRAN_ASYNC_TOKEN.sub(_airflow_provider_fivetran_async_replace, text)
