"""Allowlist analytic fields and the source key needed for updates/deletions."""

PERSON_KEY = "ФизическоеЛицо_Key"  # Source identifier needed for updates and deletions.
TABLES = {
    "students": {
        PERSON_KEY: "UUID PRIMARY KEY",
        "Пол": "TEXT",
        "Курс": "TEXT",
        "Гражданство": "TEXT",
        "ФормаОбучения": "TEXT",
        "Специальность": "TEXT",
        "ОсновнойСрокОбучения": "NUMERIC",
    },
    "employes": {
        PERSON_KEY: "UUID PRIMARY KEY",
        "ДатаРождения": "DATE",
        "Подразделение": "TEXT",
        "Должность": "TEXT",
        "ФОТ": "NUMERIC",
        "ТарифнаяСтавка": "NUMERIC",
        "Надбавка": "NUMERIC",
        "УченаяСтепень": "TEXT",
    },
}
