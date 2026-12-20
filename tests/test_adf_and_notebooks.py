"""
Checks on the Azure Data Factory JSON and the Databricks notebooks, so broken
references are caught in GitHub Actions instead of at 7am when a trigger fires.
"""

import ast
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
ADF = ROOT / "adf"
NOTEBOOKS = ROOT / "notebooks"


def load(kind: str) -> dict[str, dict]:
    return {p.stem: json.loads(p.read_text()) for p in (ADF / kind).glob("*.json")}


LINKED, DATASETS, PIPELINES, TRIGGERS = load("linkedService"), load("dataset"), load("pipeline"), load("trigger")


def references(obj, kind: str) -> list[str]:
    """Every referenceName of a given type (e.g. 'DatasetReference') anywhere inside obj."""
    text = json.dumps(obj)
    return re.findall(r'"referenceName": "([^"]+)", "type": "' + kind, text)


def test_file_names_match_object_names():
    for kind in ["linkedService", "dataset", "pipeline", "trigger"]:
        for path in (ADF / kind).glob("*.json"):
            assert json.loads(path.read_text())["name"] == path.stem


def test_every_reference_exists():
    everything = {**LINKED, **DATASETS, **PIPELINES, **TRIGGERS}
    for name, obj in everything.items():
        for ref in references(obj, "LinkedServiceReference"):
            assert ref in LINKED, f"{name} uses unknown linked service {ref}"
        for ref in references(obj, "DatasetReference"):
            assert ref in DATASETS, f"{name} uses unknown dataset {ref}"
        for ref in references(obj, "PipelineReference"):
            assert ref in PIPELINES, f"{name} uses unknown pipeline {ref}"


@pytest.mark.parametrize("name", sorted(PIPELINES))
def test_pipeline_parameters_and_variables_are_declared(name):
    properties = PIPELINES[name]["properties"]
    text = json.dumps(properties["activities"])
    for parameter in set(re.findall(r"pipeline\(\)\.parameters\.(\w+)", text)):
        assert parameter in properties.get("parameters", {}), f"{name}: undeclared parameter {parameter}"
    for variable in set(re.findall(r"variables\('(\w+)'\)", text)):
        assert variable in properties.get("variables", {}), f"{name}: undeclared variable {variable}"


@pytest.mark.parametrize("name", sorted(PIPELINES))
def test_activity_dependencies_point_at_real_activities(name):
    activities = PIPELINES[name]["properties"]["activities"]
    names = {a["name"] for a in activities}
    for activity in activities:
        for dependency in activity.get("dependsOn", []):
            assert dependency["activity"] in names, f"{name}: '{activity['name']}' depends on a missing activity"


def test_pipelines_only_call_notebooks_that_exist():
    called = set(re.findall(r"'/(\d\d_\w+)'\)", json.dumps(PIPELINES)))
    existing = {p.stem for p in NOTEBOOKS.iterdir()}
    assert called and called <= existing, f"missing notebooks: {called - existing}"


@pytest.mark.parametrize("path", sorted(NOTEBOOKS.iterdir()), ids=lambda p: p.name)
def test_notebooks_have_the_databricks_header(path):
    first_line = path.read_text().splitlines()[0]
    assert first_line in ("# Databricks notebook source", "-- Databricks notebook source")


@pytest.mark.parametrize("path", sorted(NOTEBOOKS.glob("*.py")), ids=lambda p: p.name)
def test_python_notebooks_are_valid_python(path):
    ast.parse(path.read_text())      # %pip etc. sit behind "# MAGIC", so they're comments here


@pytest.mark.parametrize("name", sorted(PIPELINES))
def test_pipelines_run_notebooks_from_the_production_folder(name):
    # production runs the copy CI deploys from main, never someone's personal Git folder
    root = PIPELINES[name]["properties"]["parameters"]["notebookRoot"]["defaultValue"]
    assert root == "/Workspace/Shared/uk-sme-distress-ews/notebooks"
