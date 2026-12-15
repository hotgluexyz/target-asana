"""Asana target class."""

from __future__ import annotations

from hotglue_singer_sdk import typing as th
from hotglue_singer_sdk.target_sdk.target import TargetHotglue

from target_asana.sinks import ProjectsSink


class TargetAsana(TargetHotglue):
    """Target for Asana."""

    name = "target-asana"
    SINK_TYPES = [ProjectsSink]

    config_jsonschema = th.PropertiesList(
        th.Property(
            "access_token",
            th.StringType,
            required=True,
            description="Bearer token sent with API requests",
        ),
        th.Property(
            "team_gid",
            th.StringType,
            required=True,
            description="Only this demo-created team may be modified",
        ),
        th.Property(
            "portfolio_gid",
            th.StringType,
            required=True,
            description="Only this demo-created portfolio may be modified",
        ),
        th.Property(
            "journal_path",
            th.StringType,
            description="Journal path; defaults to the SDK snapshot directory for hosted jobs",
        ),
    ).to_dict()


if __name__ == "__main__":
    TargetAsana.cli()
