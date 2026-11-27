"""Authenticated dashboard backend for private PostgreSQL analytics."""

import json
import os
import secrets
from datetime import date
from functools import partial
from importlib.resources import files

import pandas as pd
import plotly.express as px
import psycopg2
from flask import Flask, abort, make_response, redirect, render_template, request, send_file, url_for

from database import check_connection, load_dashboard_data
from i18n import DEFAULT_LANGUAGE, LANGUAGES, LANGUAGE_HEADER, language_or_default, translate, years

app = Flask(__name__, static_url_path="/dashboard/static")
MIN_PAYROLL_GROUP_SIZE = 5


def chart_data(figure):
    return json.loads(figure.to_json())


def bar_chart(values, title, x_label, y_label):
    data = pd.DataFrame({"x": values.index, "y": values.to_numpy()})
    return chart_data(px.bar(data, x="x", y="y", title=title, labels={"x": x_label, "y": y_label}))


def create_student_stats(df, language=DEFAULT_LANGUAGE):
    t = partial(translate, language)
    foreign_count = int((df["Гражданство"].notna() & df["Гражданство"].ne("РОССИЯ")).sum())
    specialties = df["Специальность"].value_counts().head(10)
    return {
        "total_students": len(df),
        "by_gender": df["Пол"].value_counts().to_dict(),
        "by_education_form": df["ФормаОбучения"].value_counts().to_dict(),
        "avg_study_duration": mean_if_present(pd.to_numeric(df["ОсновнойСрокОбучения"])),
        "foreign_students_count": foreign_count,
        "foreign_students_percent": (100 * foreign_count / len(df)) if len(df) else 0,
        "course_chart": chart_data(px.pie(
            df, names="Курс", title=t('Students by year of study'), hole=0.3, labels={'Курс': t('Year of study')},
        )),
        "spec_chart": bar_chart(specialties, t('Top 10 degree programs'), t('Degree program'), t('Number of students')),
        "education_form_chart": chart_data(px.pie(
            df, names="ФормаОбучения", title=t('Students by study format'), labels={'ФормаОбучения': t('Study format')},
        )),
    }


def mean_if_present(values, minimum=1):
    return values.mean() if values.count() >= minimum else None


def create_employee_stats(df, language=DEFAULT_LANGUAGE):
    t = partial(translate, language)
    df = df.copy()
    for column in ("ФОТ", "ТарифнаяСтавка", "Надбавка"):
        df[column] = pd.to_numeric(df[column])

    today = date.today()
    birthdays = pd.to_datetime(df["ДатаРождения"], errors="coerce").dt
    before_birthday = (birthdays.month > today.month) | (
        (birthdays.month == today.month) & (birthdays.day > today.day)
    )
    ages = today.year - birthdays.year - before_birthday.astype(int)
    age_counts = pd.cut(
        ages, bins=[0, 30, 40, 50, 60, float("inf")], right=False,
        labels=["<30", "30–39", "40–49", "50–59", "60+"],
    ).value_counts(sort=False)

    department_pay = df.groupby("Подразделение")["ФОТ"].agg(["count", "mean"])
    department_pay = department_pay.loc[department_pay["count"] >= MIN_PAYROLL_GROUP_SIZE, "mean"]
    position_pay = df.groupby("Должность")["ФОТ"].agg(["count", "mean"])
    position_pay = position_pay.loc[position_pay["count"] >= MIN_PAYROLL_GROUP_SIZE, "mean"]
    bonus_percent = df["Надбавка"].div(df["ТарифнаяСтавка"].where(df["ТарифнаяСтавка"] > 0)) * 100
    components = df[["ТарифнаяСтавка", "Надбавка"]].dropna()
    salary_structure = pd.DataFrame({
        'component': [t('Base salary'), t('Bonuses')],
        'amount': components.mean().tolist(),
    }) if len(components) >= MIN_PAYROLL_GROUP_SIZE else pd.DataFrame(columns=['component', 'amount'])

    return {
        "total_employees": len(df),
        "avg_salary": mean_if_present(df["ФОТ"], MIN_PAYROLL_GROUP_SIZE),
        "avg_age": mean_if_present(ages),
        "median_salary": df["ФОТ"].median() if df["ФОТ"].count() >= MIN_PAYROLL_GROUP_SIZE else None,
        "top_paid_positions": position_pay.nlargest(5).to_dict(),
        "scientific_degrees_count": int(df["УченаяСтепень"].fillna("").str.strip().ne("").sum()),
        "avg_bonus_percent": mean_if_present(bonus_percent, MIN_PAYROLL_GROUP_SIZE),
        "salary_chart": bar_chart(
            department_pay, t('Average salary by department (5+ employees)'), t('Department'), t('Average salary'),
        ),
        "age_chart": bar_chart(age_counts, t('Age groups'), t('Age'), t('Number of employees')),
        "salary_structure_chart": chart_data(px.pie(
            salary_structure, values='amount', names='component', title=t('Average salary breakdown'),
            labels={'component': t('Component'), 'amount': t('Amount')},
        )),
    }


@app.before_request
def require_gateway():
    token = os.getenv("DASHBOARD_TOKEN_FILE")
    if not token:
        abort(503)
    try:
        with open(token, "rb") as file:
            expected = file.read().strip()
    except OSError:
        abort(503)
    supplied = request.headers.get("X-UniAnalytics-Gateway", "").encode()
    if not expected or not secrets.compare_digest(expected, supplied):
        abort(403)


@app.get('/health')
def health():
    try:
        check_connection()
    except (psycopg2.Error, OSError, ValueError):
        abort(503)
    return 'OK\n'


@app.get("/")
def home():
    return redirect(url_for("index"))


@app.get("/dashboard/plotly.min.js")
def plotly_script():
    script = files("plotly").joinpath("package_data", "plotly.min.js")
    return send_file(os.fspath(script), mimetype="text/javascript", max_age=86400)


@app.get("/dashboard/")
def index():
    try:
        students, employees = load_dashboard_data()
    except (psycopg2.Error, OSError, ValueError):
        app.logger.error("Dashboard database is unavailable or not initialized.")
        abort(503, "Dashboard database is unavailable or not initialized.")

    language = language_or_default(request.headers.get(LANGUAGE_HEADER))
    response = make_response(render_template(
        "index.html",
        language=language, languages=LANGUAGES, t=partial(translate, language), years=partial(years, language),
        student_stats=create_student_stats(students, language),
        employee_stats=create_employee_stats(employees, language),
    ))
    response.headers['Cache-Control'] = 'private, no-store'
    response.headers['Content-Language'] = language
    return response
