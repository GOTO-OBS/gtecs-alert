"""Classes to represent transient alert notices."""

from __future__ import annotations

import importlib.resources
import json
import os
import re
from base64 import b64decode
from collections import Counter
from typing import Any, TypeVar, cast
from urllib.error import HTTPError
from urllib.parse import quote_plus
from urllib.request import Request, urlopen
from xml.parsers.expat import ExpatError

import astropy.units as u
import numpy as np
import requests
import xmltodict  # a dependency of hop-client
from astropy.coordinates import Angle, SkyCoord
from astropy.table import QTable
from astropy.time import Time
from astropy.utils.data import download_file
from gototile.grid import SkyGrid
from gototile.skymap import SkyMap
from gtecs.obs import database as obs_db
from hop.models import AvroBlob, JSONBlob, VOEvent

# Load the strategy definitions
with importlib.resources.files("gtecs.alert.data").joinpath("strategies.json").open("r") as f:
    STRATEGIES = json.load(f)


NoticeType = TypeVar("NoticeType", bound="Notice")


def deserialize(raw_payload: str | bytes) -> AvroBlob | JSONBlob | VOEvent:
    """Deserialize a raw payload to a hop model class.

    While hop-client does have a deserialize function, it only works with the messages
    which contain format information. Here we only have the raw payload, so we need to
    try a few different formats to see which one works.

    Valid formats:
    - VOEvent XML (produced by GCN Classic notices) -> hop.models.VOEvent
    - VOEvent JSON (GCN Notices converted to JSON by SCIMMA) -> hop.models.VOEvent
    - Avro (newer encoding format used by IGWN notices) -> hop.models.AvroBlob
    - Pure JSON (e.g. new GCN Unified schema) -> hop.models.JSONBlob
    """
    if isinstance(raw_payload, str):
        raw_payload = raw_payload.encode("utf-8")

    # Try Avro first, since it's the most specific
    try:
        return AvroBlob.deserialize(raw_payload)
    except TypeError:
        pass
    except ValueError as err:
        if "is it an avro file?" in str(err):
            pass
        else:
            raise

    # If it's valid JSON it might be a VOEvent, or else a generic JSONBlob
    try:
        return VOEvent.deserialize(raw_payload)
    except (TypeError, ExpatError):
        # Valid JSON, but not a VOEvent
        try:
            return JSONBlob.deserialize(raw_payload)
        except json.JSONDecodeError:
            pass
    except json.JSONDecodeError:
        pass  # We'll try XML parsing instead

    # If it's not Avro or JSON, try parsing it as an XML VOEvent
    try:
        return VOEvent.load(raw_payload)
    except ExpatError:
        pass

    # No valid format found
    raise ValueError("Could not parse message as Avro, JSON or XML")


class InvalidNoticeError(Exception):
    """Exception raised for invalid notice types."""

    pass


class Notice:
    """A class to represent a single transient alert notice.

    Some notices are better represented as one of the more specialised subclasses.

    Use one of the following classmethods to to create the appropriate class:
        - Notice.from_file(filepath)
        - Notice.from_url(url)
        - Notice.from_payload(raw_payload)
    """

    def __init__(self, message: AvroBlob | JSONBlob | VOEvent) -> None:  # noqa: PLR0912 PLR0915
        """Initialize a Notice from a hop.models message class."""
        self.creation_time = Time.now()

        # Store the message on the class
        self.message = message
        self.payload = self.message.serialize()["content"]
        if isinstance(self.message, (AvroBlob, JSONBlob)):
            content = self.message.content
            if isinstance(self.message.content, list):
                # Avro messages are wrapped in a list for some reason
                if len(self.message.content) == 1:
                    content = self.message.content[0]
                else:
                    raise ValueError("Multiple contents found for message")
        else:
            # VOEvents don't store their raw content
            try:
                # The payload is XML, so parse it to a dict
                payload_dict = xmltodict.parse(self.payload, attr_prefix="")
                # Remove XML-specific namespaces (taken from hop-client)
                content = {k: v for k, v in payload_dict["voe:VOEvent"].items() if ":" not in k}
            except ExpatError:
                # Older versions of hop-client converted the payload to JSON from XML,
                # and filtered out XML namespaces as above
                content = json.loads(self.payload)
        if not isinstance(content, dict):
            raise ValueError(f"Message content is not a dict: {content}")
        self.content: dict[str, Any] = content

        # Try to parse notice parameters for VOEvents
        if isinstance(self.message, VOEvent):
            # Frustratingly, the VOEvent schema allows multiple Params with the same name,
            # which makes parsing them just a bit more complicated...
            # It should never come up with GCN notices, so we'll just try making a dict
            # and raise an error if there are duplicates.
            # Plus there are grouped params, which may contain 0, 1 or more Params.
            # And again there can be multiple Params with the same name.

            # Top-level params
            if "Param" not in self.content["What"]:
                # No params (seems unlikely, but I think it's allowed)
                # Even so, I'm actually going to raise an error since allowing top_params to be None
                # is annoying for typing
                raise ValueError("VOEvent notice is missing top-level parameters")

            if isinstance(self.content["What"]["Param"], dict):
                # Only one param
                self.top_params = {
                    k: v for k, v in self.content["What"]["Param"].items() if k != "name"
                }
            else:
                # Multiple params
                param_names = [p["name"] for p in self.content["What"]["Param"]]
                duplicates = [name for name, count in Counter(param_names).items() if count > 1]
                if duplicates:
                    raise ValueError(f"Duplicate Params found: {duplicates}")
                self.top_params = {
                    p["name"]: {k: v for k, v in p.items() if k != "name"}
                    for p in self.content["What"]["Param"]
                }

            # Grouped params
            self.group_params = {}
            if "Group" in self.content["What"]:
                if isinstance(self.content["What"]["Group"], dict):
                    # only a single group, should be a list of
                    groups = [self.content["What"]["Group"]]
                else:
                    groups = self.content["What"]["Group"]
                for group in groups:
                    if "name" not in group and "type" in group:
                        # Some old (off-spec) GW notices didn't included group names, just types
                        group["name"] = group["type"]
                    group_dict = {k: v for k, v in group.items() if k not in ["name", "Param"]}
                    if "Param" not in group:
                        # No params (happens e.g. for GW Bursts - Classification & Properties)
                        self.group_params[group["name"]] = group_dict
                    elif isinstance(group["Param"], dict):
                        # Only one param
                        group_dict[group["Param"]["name"]] = {
                            k: v for k, v in group["Param"].items() if k != "name"
                        }
                        self.group_params[group["name"]] = group_dict
                    else:
                        # Multiple params
                        param_names = [p["name"] for p in group["Param"]]
                        duplicates = [
                            name for name, count in Counter(param_names).items() if count > 1
                        ]
                        if duplicates:
                            msg = f"Duplicate Params found in group {group['name']}: {duplicates}"
                            raise ValueError(msg)
                        for p in group["Param"]:
                            group_dict[p["name"]] = {k: v for k, v in p.items() if k != "name"}
                        self.group_params[group["name"]] = group_dict

        # Store and format IVORN
        # IVORNs are required for all VOEvents, but not all notices come from VOEvents.
        # We use the message IVORN as keys for all notices, so we have to make one up
        # for non-VOEvent messages.
        # TODO: Scrap IVORNs entirely, use source and event time to check uniqueness.
        if isinstance(self.message, VOEvent):
            self.ivorn = self.message.ivorn
        elif "superevent_id" in self.content:
            # It's a new-style IGWN JSON notice
            # Sadly we can't recreate the old gwnet IVORNs because they don't include the
            # number of this notice.
            # I did try getting the number of notices from the GraceDB logs, but it's slow, and
            # won't work if we don't have a connection or for e.g. old mock events where the logs
            # have been removed.
            # Also the notice and log times don't match, and they're in different formats...
            # We'll just use the date instead, that should hopefully be unique.
            # As above, we should remove IVORNs anyway.
            event_id = self.content["superevent_id"]
            notice_type = self.content["alert_type"]
            notice_time = self.content["time_created"]
            self.ivorn = f"ivo://gwnet/LVC#{event_id}_{notice_type}_{notice_time}"
        elif "$schema" in self.content:
            # It's a GCN using the Unified schema
            publisher, *rest = self.content["$schema"].split("/notices/")[-1].split("/")
            title = "_".join(rest).removesuffix(".schema.json")
            title += "_" + self.content["trigger_time"]
            self.ivorn = f"ivo://nasa.gsfc.gcn/{publisher}#{title}"
        else:
            # Some other type we don't know the format for?
            self.ivorn = "ivo://unknown/unknown#unknown"

        # Basic notice attributes
        if isinstance(self.message, VOEvent):
            self.source = self.message.ivorn.split("/")[3].split("#")[0]
            self.role = self.content["role"]
            date = self.content["Who"]["Date"]
            if date.endswith("+00:00"):  # SVOM notices add timezones which Astropy can't parse >:(
                date = date[:-6]
            self.time = Time(date)
        elif "superevent_id" in self.content:
            self.source = "LVC"  # Backwards compatibility with GCNs, IGWN (or LVK) would be better
            self.role = "observation"
            self.time = Time(self.content["time_created"])
        elif "$schema" in self.content:
            self.source = self.content["$schema"].split("/notices/")[-1].split("/")[0]
            self.role = "observation"  # Default, might be changed by subclasses e.g. tests
            self.time = Time(self.content["trigger_time"])
        else:
            self.source = "unknown"
            self.role = "unknown"
            self.time = None

        # Event sources (filled by classmethods)
        self.url = None
        self.filepath = None

        # Event properties (filled by subclasses)
        self.type = "unknown"  # e.g. INITIAL, OBSERVATION, RETRACTION
        self.event_type = "unknown"  # e.g. GW, GRB, NU
        self.event_id = None  # e.g. S190510g, 579943502
        self.event_time = None
        self.position = None
        self.position_error = None
        self.skymap = None
        self.skymap_url = None
        self.skymap_file = None
        self._grid = None
        self.grid_tiles = None
        self.selected_tiles = None

    def __repr__(self) -> str:
        """Return a string representation of the Notice."""
        return f"{self.__class__.__name__}(ivorn={self.ivorn})"

    def __eq__(self, other: object) -> bool:
        """Check if two Notice objects are equal based on their message content."""
        if not isinstance(other, Notice):
            return NotImplemented
        return self.message == other.message

    def __hash__(self) -> int:
        """Return a hash based on the message content."""
        return hash(self.message)

    @staticmethod
    def _get_subclass(message: AvroBlob | JSONBlob | VOEvent) -> Notice:  # noqa: PLR0911
        """Get the correct class of notice by trying each subclass."""
        base_notice = Notice(message)
        try:
            if base_notice.source.upper() == "LVC":
                # We split retractions out into their own class
                if (
                    hasattr(base_notice, "top_params")
                    and "AlertType" in base_notice.top_params
                    and base_notice.top_params["AlertType"]["value"].upper() == "RETRACTION"
                ) or (
                    "alert_type" in base_notice.content
                    and base_notice.content["alert_type"].upper() == "RETRACTION"
                ):
                    return GWRetractionNotice(message)
                else:
                    return GWNotice(message)
            elif base_notice.source.upper() == "FERMI":
                return FermiNotice(message)
            elif base_notice.source.upper() == "SWIFT":
                return SwiftNotice(message)
            elif base_notice.source.upper() == "GECAM":
                return GECAMNotice(message)
            elif base_notice.source.upper() == "EINSTEIN_PROBE":
                return EinsteinProbeNotice(message)
            elif base_notice.source.upper() == "FSC":
                # FSC is the "French Science Center" for SVOM notices.
                return SVOMNotice(message)
            elif base_notice.source.upper() == "AMON":
                # AMON is the "Astrophysical Multimessenger Observatory Network",
                # and there are several different types of notices they produce.
                # For now we only care about the IceCube neutrino alerts.
                if hasattr(base_notice, "ivorn") and "ICECUBE" in base_notice.ivorn:
                    return IceCubeNotice(message)
                else:
                    pass
        except InvalidNoticeError:
            # For whatever reason the notice isn't valid, so fall back to the default class
            pass
        return base_notice

    @classmethod
    def from_message(cls: type[NoticeType], message: AvroBlob | JSONBlob | VOEvent) -> NoticeType:
        """Create a Notice (or appropriate subclass) from a hop.models message class."""
        notice = cls._get_subclass(message)
        if cls not in (Notice, notice.__class__):
            raise ValueError(f"Subtype mismatch (`{notice.__class__.__name__}` detected)")
        return cast(NoticeType, notice)

    @classmethod
    def from_payload(cls: type[NoticeType], payload: str | bytes) -> NoticeType:
        """Create a Notice (or appropriate subclass) from a raw message payload."""
        # We need to try and deserialize the payload to get the correct message model
        message = deserialize(payload)
        return cls.from_message(message)

    @classmethod
    def from_url(
        cls: type[NoticeType], url: str | Request, timeout: float | None = 5
    ) -> NoticeType:
        """Create a Notice (or appropriate subclass) by downloading from the given URL."""
        with urlopen(url, timeout=timeout) as r:  # noqa: S310
            payload = r.read()
        notice = cls.from_payload(payload)
        notice.url = url  # store the URL for reference
        return notice

    @classmethod
    def from_file(cls: type[NoticeType], filepath: str | os.PathLike[str]) -> NoticeType:
        """Create a Notice (or appropriate subclass) from a file."""
        with open(filepath, "rb") as f:
            payload = f.read()
        notice = cls.from_payload(payload)
        notice.filepath = filepath  # store the file path for reference
        return notice

    @property
    def event_name(self) -> str:
        """Get the event name string.

        This is a combination of "{notice.source}_{notice.event_id}",
        e.g. LVC_S190510g, Fermi_579943502.

        If an alert isn't given a unique ID, we'll use the event time as the identifier.
        """
        if self.event_id is not None:
            return f"{self.source}_{self.event_id}"
        elif self.event_time is not None:
            return f"{self.source}_{self.event_time.isot}"
        else:
            return f"{self.source}_<unknown>"

    def save(self, path: str | os.PathLike[str]) -> str:
        """Save this notice to a file in the given directory."""
        if not os.path.exists(path):
            os.mkdir(path)

        filename = quote_plus(self.ivorn)
        out_path = os.path.join(path, filename)
        with open(out_path, "wb") as f:
            f.write(self.payload)
        return out_path

    def get_skymap(self, nside: int = 128, **kwargs: Any) -> SkyMap | None:
        """Return the skymap as a `gototile.skymap.SkyMap` object, or None if unavailable."""
        if self.skymap is not None:
            # Don't do anything if the skymap has already been downloaded/created
            # This will also be true for IGWN alerts with embedded skymaps
            return self.skymap

        # Try to download the skymap from a given URL
        if self.skymap_url is not None:
            try:
                # The file gets stored in /tmp/
                # Don't cache, force redownload every time
                # https://github.com/GOTO-OBS/goto-alert/issues/36
                # Pass any other arguments (e.g. timeout, show_progress)
                try:
                    skymap_file = download_file(self.skymap_url, cache=False, **kwargs)
                except Exception:
                    # Maybe it's a local file?
                    skymap_file = self.skymap_url
                self.skymap = SkyMap.from_fits(skymap_file)
                if self.skymap.header is None:
                    raise ValueError("Failed to create skymap from FITS file")
                self.skymap.header["filename"] = skymap_file
                self.skymap_file = skymap_file
            except Exception:
                # Some error meant we can't download the skymap
                # If we have a position we can try and create our own
                if self.position is not None:
                    pass
                else:
                    raise

        # If the notice includes coordinates then create a Gaussian skymap
        # This can also be used as a fallback if the skymap download fails
        if self.skymap is None and self.position is not None and self.position_error is not None:
            self.skymap = SkyMap.from_position(
                self.position.ra.deg,
                self.position.dec.deg,
                self.position_error.deg,
                nside=nside,
            )
            self.skymap_file = None

        return self.skymap

    def get_tiles(self, grid: SkyGrid | None = None, regrade_nside: int = 128) -> QTable:
        """Apply the skymap for this notice to the given grid."""
        if self.grid_tiles is not None and (grid is None or self._grid == grid):
            return self.grid_tiles

        if grid is None or not isinstance(grid, SkyGrid):
            # If we're not given a grid, try getting it from the ObsDB
            try:
                with obs_db.session_manager() as session:
                    db_grid = obs_db.get_current_grid(session)
                    grid = db_grid.skygrid
            except Exception as err:
                raise ValueError("No grid provided and cannot get current grid from ObsDB") from err

        # We need a skymap to select tiles
        if self.skymap is None:
            raise ValueError("Cannot select tiles without a skymap")

        # If the skymap is too big we regrade before applying it to the grid
        skymap = self.skymap.copy()
        if skymap.is_moc is False and (skymap.nside > regrade_nside or skymap.order == "RING"):
            skymap.regrade(nside=regrade_nside, order="NESTED")

        # Apply to the grid and get the sorted tile table
        grid.apply_skymap(skymap)
        grid_tiles = grid.get_table()
        grid_tiles.sort("prob", reverse=True)

        # Cache the grid and tiles to save time for future calls (especially if we had to regrade)
        self._grid = grid.copy()
        self.grid_tiles = grid_tiles.copy()

        return self.grid_tiles

    def select_tiles(self, grid: SkyGrid | None = None) -> QTable:
        """Select grid tiles for this notice using the strategy limits."""
        if self.selected_tiles is not None and (grid is None or self._grid == grid):
            return self.selected_tiles

        if grid is None or not isinstance(grid, SkyGrid):
            # If we're not given a grid, try getting it from the ObsDB
            try:
                with obs_db.session_manager() as session:
                    db_grid = obs_db.get_current_grid(session)
                    grid = db_grid.skygrid
            except Exception as err:
                raise ValueError("No grid provided and cannot get current grid from ObsDB") from err

        # Get the full tile table (this will require the skymap, and will also cache the grid)
        grid_tiles = self.get_tiles(grid)

        # We need a strategy to select tiles, retraction or ignore notices won't have one.
        # Retractions will have already failed to get the skymap above, so this is just
        # if we're ignoring the notice.
        # We could raise an error, but returning an empty table seems cleaner.
        if self.strategy_dict is None:
            return grid_tiles[0:0]

        # Select tiles within the skymap contour and above the minimum probability threshold
        mask = (grid_tiles["contour"] < self.strategy_dict["skymap_contour"]) & (
            grid_tiles["prob"] > self.strategy_dict["min_tile_prob"]
        )
        selected_tiles = grid_tiles[mask]
        selected_tiles.sort("prob", reverse=True)

        if len(selected_tiles) > self.strategy_dict["max_tiles"]:
            # Limit to only the N highest probability tiles
            selected_tiles = selected_tiles[: self.strategy_dict["max_tiles"]]

        # Cache the selected tiles to save time for future calls
        self.selected_tiles = selected_tiles.copy()

        return self.selected_tiles

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        return "DEFAULT"

    @staticmethod
    def get_strategy_details(  # noqa: PLR0912
        name: str = "DEFAULT", time: Time | None = None
    ) -> dict[str, Any] | None:
        """Get details of the requested strategy."""
        name = name.upper()
        if time is None:
            time = Time.now()

        if name in ["IGNORE", "RETRACTION"]:
            # Special cases
            return None

        # Get the correct strategy for the given key
        try:
            strategy_dict = STRATEGIES[name].copy()
        except KeyError as err:
            raise ValueError(f"Unknown strategy: {name}") from err

        # Check all the required keys are present
        if "cadence" not in strategy_dict:
            raise ValueError(f"Undefined cadence for strategy {name}")
        if "constraints" not in strategy_dict:
            raise ValueError(f"Undefined constraints for strategy {name}")
        if "exposure_sets" not in strategy_dict:
            raise ValueError(f"Undefined exposure sets for strategy {name}")

        # Fill out the cadence strategy based on the given time
        # NB A list of multiple cadence strategies can be given, which makes this more awkward!
        # We assume subsequent cadences start after the previous one ends.
        if isinstance(strategy_dict["cadence"], dict):
            cadences = [strategy_dict["cadence"]]
        else:
            cadences = strategy_dict["cadence"]
        for i, cadence in enumerate(cadences):
            if i == 0:
                # Start the first one immediately
                cadence["start_time"] = time
            else:
                # Start the next one after the previous one ends
                cadence["start_time"] = cadences[i - 1]["start_time"]
            if "delay_hours" in strategy_dict:
                # Delay the start by the given time
                cadence["start_time"] += strategy_dict["delay_hours"] * u.hour
            cadence["stop_time"] = cadence["start_time"] + strategy_dict["valid_hours"] * u.hour
        if len(cadences) == 1:
            strategy_dict["cadence"] = cadences[0]
        else:
            strategy_dict["cadence"] = cadences

        return strategy_dict

    @property
    def strategy_dict(self) -> dict[str, Any] | None:
        """Get the observing strategy details."""
        if not hasattr(self, "_strategy_dict"):
            self._strategy_dict = self.get_strategy_details(self.strategy)
        return self._strategy_dict

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""
        return msg


class GWNotice(Notice):
    """A class to represent a Gravitational Wave detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:  # noqa: PLR0912 PLR0915
        """Initialize a GWNotice from a raw message payload."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "LVC":
            raise InvalidNoticeError(f'Invalid source for GW notice: "{self.source}"')

        # Event properties
        self.event_type = "GW"
        if isinstance(self.message, VOEvent):
            # Classic VOEvent format
            self.type = self.top_params["AlertType"]["value"].upper()
            self.event_id = self.top_params["GraceID"]["value"]  # e.g. S190510g
            self.gracedb_url = self.top_params["EventPage"]["value"]
            self.instruments = self.top_params["Instruments"]["value"]
            self.group = self.top_params["Group"]["value"]  # CBC or Burst
            self.pipeline = self.top_params["Pipeline"]["value"]
            self.far = float(self.top_params["FAR"]["value"])  # In Hz
            try:
                self.significant = self.top_params["Significant"]["value"] == "1"
            except KeyError:
                # Fallback for older notices that didn't include the significance
                # This uses the "official" definition of 1/month for CBC and 1/year for bursts,
                # see https://emfollow.docs.ligo.org/userguide/analysis/index.html#alert-threshold
                if (
                    self.group == "CBC"
                    and self.far < 12 / (60 * 60 * 24 * 365)
                    or self.group == "Burst"
                    and self.far < 1 / (60 * 60 * 24 * 365)
                ):
                    self.significant = True
                else:
                    self.significant = False
            if self.group == "CBC":
                self.classification = {
                    k: float(v["value"])
                    for k, v in self.group_params["Classification"].items()
                    if "value" in v
                }
                self.properties = {
                    k: float(v["value"])
                    for k, v in self.group_params["Properties"].items()
                    if "value" in v
                }
            else:
                self.classification = None
                self.properties = None
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            # Get the skymap URL to download later
            try:
                skymap_group = self.group_params["GW_SKYMAP"]
            except KeyError as err:
                skymap_group = None
                # Some old notices used the name of the pipeline (e.g. bayestar) instead
                for group_name in self.group_params:
                    if self.group_params[group_name]["type"] == "GW_SKYMAP":
                        skymap_group = self.group_params[group_name]
                        break
                if skymap_group is None:
                    raise ValueError("No skymap group found") from err
            self.skymap_url = skymap_group["skymap_fits"]["value"]
            # Get external coincidence, if any
            try:
                external_group = self.group_params["External Coincidence"]
                self.external = {
                    "gcn_notice_id": int(external_group["External_GCN_Notice_Id"]["value"]),
                    "ivorn": external_group["External_Ivorn"]["value"],
                    "observatory": external_group["External_Observatory"]["value"],
                    "search": external_group["External_Search"]["value"],
                    "time_difference": float(external_group["Time_Difference"]["value"]),
                    "time_coincidence_far": float(external_group["Time_Coincidence_FAR"]["value"]),
                    "time_sky_position_coincidence_far": float(
                        external_group["Time_Sky_Position_Coincidence_FAR"]["value"]
                    ),
                    "combined_skymap_url": external_group["joint_skymap_fits"]["value"],
                }
                # Override the skymap URL with the combined skymap
                self.skymap_url_original = self.skymap_url
                self.skymap_url = self.external["combined_skymap_url"]
            except KeyError:
                self.external = None
        else:
            # New IGWN Kafka format
            self.type = self.content["alert_type"].upper()
            self.role = "test" if self.content["superevent_id"].startswith("M") else "observation"
            self.event_id = self.content["superevent_id"]
            self.gracedb_url = self.content["urls"]["gracedb"]
            self.instruments = self.content["event"]["instruments"]
            self.group = self.content["event"]["group"]
            self.pipeline = self.content["event"]["pipeline"]
            self.far = float(self.content["event"]["far"])
            self.significant = self.content["event"]["significant"]
            if self.group == "CBC":
                self.classification = self.content["event"]["classification"]
                self.properties = self.content["event"]["properties"]
            else:
                self.classification = None
                self.properties = None
            self.event_time = Time(self.content["event"]["time"])
            # Load the embedded skymap
            self.skymap = self._decode_skymap(self.content["event"]["skymap"])
            if "skymap_filename" in self.content["event"]:
                # Newer IGWN alerts include the filename
                if self.skymap.header is None:
                    raise ValueError("Skymap has no FITS header")
                self.skymap.header["filename"] = self.content["event"]["skymap_filename"]
            del self.content["event"]["skymap"]  # It's still stored in the payload if needed
            # Get external coincidence, if any
            if self.content["external_coinc"] is not None:
                self.external = self.content["external_coinc"].copy()
                # Override the original skymap with the combined skymap
                if (
                    "combined_skymap" in self.external
                    and self.external["combined_skymap"] is not None
                ):
                    self.skymap_original = self.skymap.copy()
                    self.skymap = self._decode_skymap(self.external["combined_skymap"])
                    if self.skymap.header is None:
                        raise ValueError("Combined skymap has no FITS header")
                    if "combined_skymap_filename" in self.external:
                        self.skymap.header["filename"] = self.external["combined_skymap_filename"]
                    del self.content["external_coinc"]["combined_skymap"]
                    del self.external["combined_skymap"]
            else:
                self.external = None

    @staticmethod
    def _decode_skymap(skymap_bytes: str | bytes) -> SkyMap:
        """Decode the embedded skymap data."""
        if isinstance(skymap_bytes, str):
            # IGWN JSON skymaps are base64-encoded
            # https://emfollow.docs.ligo.org/userguide/tutorial/receiving/gcn.html
            try:
                skymap_bytes = b64decode(skymap_bytes)
            except Exception as err:
                raise ValueError("Failed to decode base64-encoded skymap") from err
        skymap = SkyMap.from_fits(skymap_bytes)
        return skymap

    def get_gracedb_files(self) -> list[str]:
        """Get a list of files associated with this event in GraceDB."""
        if hasattr(self, "_gracedb_files"):
            return self._gracedb_files
        url = self.gracedb_url.replace("superevents", "api/superevents").replace("view", "files")
        r = requests.get(url, timeout=5)
        r.raise_for_status()
        self._gracedb_files = [f for f in r.json().values()]  # JSON is a dict of {filename: url}
        return self._gracedb_files

    def get_gracedb_logs(self) -> list[dict[str, Any]]:
        """Get the logs associated with this event from GraceDB."""
        if hasattr(self, "_gracedb_logs"):
            return self._gracedb_logs
        url = self.gracedb_url.replace("superevents", "api/superevents").replace("view", "logs")
        r = requests.get(url, timeout=5)
        r.raise_for_status()
        self._gracedb_logs = r.json()["log"]
        return self._gracedb_logs

    @property
    def _filename(self) -> str:
        """Reproduce the notice filename."""
        # Note we can't include the GraceDB version number (the ',0' at the end) for IGWN alerts,
        # since that's not included in the message payload.
        if isinstance(self.message, VOEvent):
            filename = self.message.ivorn.split("#")[-1] + ".xml"
        elif isinstance(self.message, JSONBlob):
            filename = f"{self.event_id}-{self.type.lower()}.json"
        elif isinstance(self.message, AvroBlob):
            filename = f"{self.event_id}-{self.type.lower()}.avro"
        return filename

    def _get_matching_notice(self, notice_type: str) -> GWNotice:
        """Get the corresponding notice of the given type for this event."""
        if notice_type.lower() not in ["xml", "avro", "json"]:
            raise ValueError("Unknown notice type")
        # Check the logs for the notices released around the same time
        gracedb_logs = self.get_gracedb_logs()

        # We can't just check the filename, because IGWN notices of the same alert type share
        # the same filename (just adding the version number afterwards) and we don't know
        # which version this is.
        # So we need to match the name and the time.
        # But apparently the log created time doesn't necessarily match the creation time in the
        # event, so we check to within a few seconds. Hopefully that's good enough.
        time_margin = 5 * u.second
        matched_logs = []
        for log in gracedb_logs:
            log_time = Time.strptime(log["created"], "%Y-%m-%d %H:%M:%S %Z")
            if (
                log["filename"].endswith(notice_type.lower())
                and self.type.lower() in log["filename"].lower()
                and abs(log_time - self.time).to("second") < time_margin
            ):
                matched_logs.append(log)
        if len(matched_logs) == 0:
            # Since 2026, VOEvents are no longer being produced for IGWN alerts
            # So it's likely that this will fail.
            raise ValueError("No matching notice found")
        if len(matched_logs) > 1:
            raise ValueError("Multiple matching notices found")
        notice_log = matched_logs[0]

        # Now we can get the file URL from the log and download it
        notice_url = notice_log["file"]
        return GWNotice.from_url(notice_url)

    def _get_voevent(self) -> GWNotice:
        """Get the corresponding VOEvent notice for this IGWN notice from GraceDB."""
        if hasattr(self, "_matching_xml"):
            return self._matching_xml
        self._matching_xml = self._get_matching_notice("xml")
        return self._matching_xml

    def _get_avro(self) -> GWNotice:
        """Get the corresponding Avro notice for this VOEvent notice from GraceDB."""
        if hasattr(self, "_matching_avro"):
            return self._matching_avro
        self._matching_avro = self._get_matching_notice("avro")
        return self._matching_avro

    def _get_json(self) -> GWNotice:
        """Get the corresponding JSON notice for this VOEvent notice from GraceDB."""
        if hasattr(self, "_matching_json"):
            return self._matching_json
        self._matching_json = self._get_matching_notice("json")
        return self._matching_json

    @property
    def gwskynet(self) -> dict[str, Any] | None:
        """Get the GWSkyNet details for this notice."""
        if hasattr(self, "_gwskynet"):
            return self._gwskynet
        self._gwskynet = self.get_gwskynet()
        return self._gwskynet

    def get_gwskynet(self) -> dict[str, Any] | None:  # noqa: PLR0912
        """Download any GWSkyNet details for this notice from GraceDB.

        The GWSkyNet details are stored in a JSON file created after the skymap,
        so they are not included in the notice. We have to download them separately.
        """
        # The GWSkyNet files are hosted on GraceDB.
        # We want to get the file that corresponds to the skymap for this notice.
        # Right now that's really awkward...
        # First off there's no way to know which gwskynet.json file is the correct one,
        # without downloading them all and checking the skymap name.
        # But originally IGWN notices don't even include the name of skymap file!
        # So we had to get the matching VOEvent notice, then get the skymap name from that,
        # then get the matching GWSkyNet file.
        # This is also very time consuming with all the downloads and queries, so we really don't
        # want to do it unless we have to.
        # However, there's a shortcut: we can read the event logs and get the GWSkyNet params from
        # there. It's hacky, and they only log to 3 dp, but it's a lot quicker.

        # First we'll get the log files from GraceDB, and check if there are any GWSkyNet files.
        # This is an initial check to save time, we'd have to get the logs later anyway
        # but if there aren't any files we might as well return None now.
        try:
            gracedb_logs = self.get_gracedb_logs()
        except requests.exceptions.HTTPError:
            # If we can't get the logs, it might be an old test notice and the logs are deleted
            return None
        if not any(["gwskynet" in log["filename"] for log in gracedb_logs]):
            # No GWSkyNet files in the logs for this event, so no point continuing.
            return None

        # We need the skymap name to find the correct GWSkyNet file.
        # VOEvent notices always included the skymap URL, which had the filename in it.
        # For old IGWN notices we have to download the VOEvent notice to get it.
        # Thankfully, newer IGWN notices have started to include the filename.
        skymap_name = None
        if self.skymap_url is not None:
            skymap_name = self.skymap_url.split("/")[-1]
        elif (
            self.skymap is not None
            and self.skymap.header is not None
            and "filename" in self.skymap.header
        ):
            skymap_name = self.skymap.header["filename"]
        else:
            # Try getting the corresponding VOEvent notice
            voevent_notice = self._get_voevent()
            if voevent_notice.skymap_url is not None:
                skymap_name = voevent_notice.skymap_url.split("/")[-1]
        if skymap_name is None:
            # We can't find the skymap name, so we can't find the right file.
            return None

        # Now look through the GraceDB logs for the GWSkyNet log that matches the skymap name
        # We can get the skymap and the score values (to 3dp) from the log without having to
        # download the file, but it takes a bit of parsing...
        gwskynet_logs = []
        for log in gracedb_logs:
            if log["filename"] == "gwskynet.json" and log["comment"].startswith(
                "GWSkyNet annotation"
            ):
                # Extract the GWSkyNet score and skymap name from the log comment.
                url_pattern = r'href="([^"]+)"'
                url_match = re.search(url_pattern, log["comment"])
                scores_pattern = r"score:\s*([\d.]+),.*?FAP:\s*([\d.]+),.*?FNP:\s*([\d.]+)\."
                scores_match = re.search(scores_pattern, log["comment"])
                if url_match and scores_match:
                    data = {
                        "url": log["file"],
                        "created": Time.strptime(log["created"], "%Y-%m-%d %H:%M:%S %Z"),
                        "skymap": url_match.group(1).split("/")[-1],
                        "skymap_url": "https://gracedb.ligo.org" + url_match.group(1),
                        "score": float(scores_match.group(1)),
                        "fap": float(scores_match.group(2)),
                        "fnp": float(scores_match.group(3)),
                    }
                    gwskynet_logs.append(data)
        if len(gwskynet_logs) == 0:
            return None
        # Filter to only the logs that match the skymap name, and sort by creation time.
        matched_logs = sorted(
            [log for log in gwskynet_logs if log["skymap"] == skymap_name],
            key=lambda x: x["created"],
        )
        if len(matched_logs) == 0:
            return None
        if len(matched_logs) > 1:
            # Not an error, apparently this can happen
            # e.g. https://gracedb.ligo.org/api/superevents/S241125n/files/gwskynet.json,0
            #  and https://gracedb.ligo.org/api/superevents/S241125n/files/gwskynet.json,1
            # They're identical files, I don't know why it was uploaded twice
            # We'll just use the latest one in case it was updated for some reason
            pass
        gwskynet_data = matched_logs[-1]
        return gwskynet_data

    @classmethod
    def from_gracedb(  # noqa: PLR0912 PLR0915
        cls: type[GWNotice], name: str, which_notice: int | str = "last"
    ) -> GWNotice | GWRetractionNotice:
        """Create a GWNotice by downloading the VOEvent XML from GraceDB.

        Arguments:
            name (str):
                Options are:
                1) The event ID.
                   Examples: 'S190510g' or 'MS260810o'.
                   The exact notice fetched will depend on the `which_notice` argument.
                2) The full XML notice name, containing the notice number and type.
                   Examples: 'S230621ap-1-Preliminary' or 'MS260810o-3-Retraction'.
                   In this case `which_notice` is ignored, and that exact notice will be downloaded,
                   if it exists.
                   Note since 2026 XML notices are no longer released for new events, so this
                   option is not available for newer events.
                3) The new IGWN notice name, the event ID followed by notice type.
                   Examples: 'S230621ap-preliminary' or 'MS260810o-initial'.
                   These notices don't contain the overall notice count number, and versions are
                   stored separately. In this case `which_notice` will be used to determine which
                   of the matching notices of that type to download.

            which_notice (str or int):
                Which notice to download. Can be "first", "last" or an integer.
                Usage depends on which option is used for `name`:
                1) If just the event ID is given, then all notices of that event will be checked,
                   (regardless of type), sorted by time, and either the first, last or Nth notice
                   will be returned.
                   Note if an integer is given, it is 1-indexed, so "1" is the first notice,
                   "2" is the second, etc, of any type, matching the old XML notice convention.
                2) `which_notice` is ignored if the full XML notice name is given.
                3) If the new IGWN notice name is given, then all notices of that type will be
                   checked, sorted by time, and either the first, last or Nth notice will be
                   returned depending on `which_notice`.
                   Note in this case the integer refers to the 0-indexed version of that notice
                   type, NOT the overall notice count as used to exist for XML notices.
                   It is 0-indexed, so "0" is the first notice of that type, "1" is the second, etc.
                   For example, `name="S230621ap-preliminary` and `which_notice=0` would give the
                   first preliminary notice, what would might previously be called
                   "S230621ap-1-Preliminary" in the old XML naming convention.
                   On the other hand `name="S230621ap-initial` and `which_notice=0` is the first
                   initial notice, which might previously be called "S230621ap-3-Initial" (assuming
                   there were two earlier preliminary notices i.e. "1-Preliminary" and
                   "2-Preliminary").

            This is confusing, but the best way I could come up with to deal with IGWN
            dropping the otherwise really helpful notice counter.

        """
        if not (
            (isinstance(which_notice, int) and which_notice >= 0)
            or which_notice in ["first", "last"]
        ):
            raise ValueError('which_notice must be "first", "last" or a positive integer')

        # Extract the event ID
        template = re.compile(r"([A-Z]+\d{6}[a-z]+)(.*)")
        match = template.match(name)
        if match is None:
            raise ValueError(f"Invalid event name: {name}")
        event_id, notice_type = match.groups()

        # First we can check if the notice type matches the classic XML format, in which case
        # we can just download that exact notice from GraceDB.
        template = re.compile(r"-\d+-[A-Za-z]+")
        if template.match(notice_type):
            notice_url = f"https://gracedb.ligo.org/api/superevents/{event_id}/files/{name}.xml,0"
            try:
                if "retraction" in notice_url.lower():
                    return GWRetractionNotice.from_url(notice_url)
                return cls.from_url(notice_url)
            except HTTPError as err:
                if "404" in str(err):
                    msg = f'Notice "{name}" not found in GraceDB (url={notice_url})'
                    raise ValueError(msg) from err
                else:
                    raise

        # Otherwise we're going to need to look at all the notices for this event.
        # Start by getting the event logs.
        url = f"https://gracedb.ligo.org/api/superevents/{event_id}/logs/"
        r = requests.get(url, timeout=5)
        data = json.loads(r.content.decode())
        if "error" in data:
            raise ValueError(f"Error getting logs for event {event_id}: {data['error']}")
        logs = data["log"]

        # There are two types of notices: the old XML notices, and the new IGWN notices which
        # come in JSON and Avro formats. Older events will only have XML (e.g. S190928c),
        # newer events will only have IGWN notices (e.g. any recent mock event),
        # and some events will have both (e.g. S200215f).
        xml_template = re.compile(rf"^{event_id}-\d+-[A-Za-z]+\.xml$")
        igwn_template = re.compile(rf"^{event_id}-[A-Za-z]+\.json$")
        xml_logs = sorted(
            [log for log in logs if xml_template.match(log["filename"])],
            key=lambda log: Time.strptime(log["created"], "%Y-%m-%d %H:%M:%S %Z"),
        )
        igwn_logs = sorted(
            [log for log in logs if igwn_template.match(log["filename"])],
            key=lambda log: Time.strptime(log["created"], "%Y-%m-%d %H:%M:%S %Z"),
        )
        if len(xml_logs) + len(igwn_logs) == 0:
            raise ValueError(f"No notices found for event {event_id}")

        if notice_type == "":
            # 1) Just the event ID was given, so select from all the available notices.
            # Default to XML, though it's a bit arbitrary.
            logs = xml_logs if len(xml_logs) > 0 else igwn_logs
            if which_notice == "first":
                index = 0
            elif which_notice == "last":
                index = -1
            else:
                # `which_notice` will be 1-indexed, matching the overall notice count
                if which_notice > len(logs):
                    msg = f"Event {event_id} only has {len(logs)} notices: "
                    msg += f"[{', '.join([log['file'].split('/')[-1] for log in logs])}]"
                    raise ValueError(msg)
                index = which_notice - 1

        else:
            # This will be a request based on the notice type, e.g. "preliminary" or "initial".
            # We'll need to use which_notice to select which one.
            # This only applies to IGWN notices, since XML notices have the count in the filename.
            if len(igwn_logs) == 0:
                raise ValueError(f"No IGWN notices found for event {event_id}")
            notice_type = notice_type.strip("-").lower()
            logs = [log for log in igwn_logs if notice_type in log["filename"]]
            if len(logs) == 0:
                msg = f'No notices of type "{notice_type}" found for event {event_id}'
                raise ValueError(msg)
            if which_notice == "first":
                index = 0
            elif which_notice == "last":
                index = -1
            else:
                # `which_notice` will be 0-indexed, matching version numbers for each notice type
                if which_notice > len(logs) - 1:
                    msg = f"Event {event_id} only has {len(logs)} {notice_type} notices: "
                    msg += f"[{', '.join([log['file'].split('/')[-1] for log in logs])}]"
                    raise ValueError(msg)
                index = which_notice

        # Finally get the url and return the correct notice
        notice_url = logs[index]["file"]
        try:
            if "retraction" in notice_url.lower():
                return GWRetractionNotice.from_url(notice_url)
            return cls.from_url(notice_url)
        except HTTPError as err:
            # This shouldn't really happen in this case, since we're using the URLs straight from
            # the GraceDB logs. But good catch it anyway.
            if "404" in str(err):
                msg = f'Notice "{name}" not found in GraceDB (url={notice_url})'
                raise ValueError(msg) from err
            else:
                raise

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:  # noqa: PLR0915
        """Get the observing strategy key."""
        if self.skymap is None:
            raise ValueError("Cannot determine strategy without skymap")

        def isCoincident(notice: GWNotice) -> bool:
            """Test for if this notice is coincident with another event.

            We will always prioritise the notices with RAVEN external coincidence data.
            """
            return notice.external is not None

        def isReal(notice: GWNotice, far_factor: float = 1, skynet_cutoff: float = 0.5) -> bool:
            """Test for if this event is likely to be significant.

            The primary test is the False Alarm Rate (FAR), which has a different
            significance threshold for CBC and Burst events.
            The default is 1/month (12/year) for CBCs and 1/year for Bursts, but it
            can be increased by the far_factor parameter.
            We also select any notices with the significant flag set, since there are some cases
            where they are not consistent (see S230615az).

            Finally, if a notice is not significant we will still select it based on its
            GWSkyNet score. Currently this requires the GWSkyNet details to be downloaded
            separately, which can take a while, especially for early IGWN alerts which don't
            contain the skymap names (see get_gwskynet() for details).

            """
            return (
                notice.significant
                or notice.group == "CBC"
                and (notice.far * 60 * 60 * 24 * 365) < (12 * far_factor)
                or notice.group == "Burst"
                and (notice.far * 60 * 60 * 24 * 365) < (1 * far_factor)
                or notice.gwskynet is not None
                and notice.gwskynet["score"] > skynet_cutoff
            )

        def isBright(
            notice: GWNotice,
            prob_cutoff: float = 0.5,
            ns_dist_cutoff: float = 250,
            bh_dist_cutoff: float = 250,
        ) -> bool:
            """Test for if GOTO could likely observe a counterpart to this notice.

            This depends on the progenitors (for CBC events), plus distance.
            We first use the NS probability (pBNS+pNSBH) over the probability that the event is
            non-terrestrial (1-pTerrestrial, or pBNS+pNSBH+pBBH). This is essentially the
            HasNS property, but it seems more reliable.
            We then have two different distance cutoffs, which are used in the NS-like and
            BH-like cases (the latter also applying to Bursts with no classification info).

            """
            if notice.skymap is None or notice.skymap.header is None:
                raise ValueError("Notice must have a skymap with a header")
            if "distmean" in notice.skymap.header:
                # subtract one sigma from the distance, so we're at the closest edge
                distance = notice.skymap.header["distmean"] - notice.skymap.header["diststd"]
            else:
                distance = None
            if notice.classification is not None:
                prob_ns = notice.classification["BNS"] + notice.classification["NSBH"]
                prob_astro = 1 - notice.classification["Terrestrial"]
                weighted_pns = prob_ns / prob_astro
            else:
                weighted_pns = 0

            if weighted_pns > prob_cutoff:
                if distance is not None and distance < ns_dist_cutoff:
                    return True
            elif distance is not None and distance < bh_dist_cutoff:
                return True
            return False

        def isClose(notice: GWNotice, dist_cufoff: float = 2000) -> bool:
            """Test for if this notice meets the distance cutoff.

            Some notices don't include distance infomation, we return False for them.

            """
            if notice.skymap is None or notice.skymap.header is None:
                raise ValueError("Notice must have a skymap with a header")
            if "distmean" in notice.skymap.header:
                # subtract one sigma from the distance, so we're at the closest edge
                distance = notice.skymap.header["distmean"] - notice.skymap.header["diststd"]
                if distance < dist_cufoff:
                    return True
            return False

        def isQuick(
            notice: GWNotice, selection_contour: float = 0.95, tile_cutoff: int = 120
        ) -> bool:
            """Test for if we could observe this notice quickly.

            This is clearly more subjective and specific to GOTO. Area (aka number of tiles)
            is the main factor. We could consider the exposure time per tile, but assuming that's
            constant (aside from slew time) it's not really necessary.
            Basic rule of thumb is 5 minutes per tile, so 120 tiles in an average 10 hour night.

            And note we just filter the full tile list, not the notice.selected_tiles() which
            requires the notice strategy. Obviously at this point we're trying to decide the
            strategy, so we can't use that here!

            """
            grid_tiles = notice.get_tiles()
            mask = grid_tiles["contour"] < selection_contour
            return sum(mask) < tile_cutoff

        # Strategy parameters
        # TODO: add to params?
        FAR_FACTOR = 1
        SKYNET_CUTOFF = 0.9
        PROB_CUTOFF = 0.5
        NS_DIST_CUTOFF = 400
        BH_DIST_CUTOFF = 200
        DIST_CUTOFF = 2000
        SELECTION_CONTOUR = 0.95
        TILE_CUTOFF = 60

        if isCoincident(self):
            # External coincidences are always highest priority, regardless of other factors.
            strategy = "GW_RANK_1"
        elif not isReal(self, FAR_FACTOR, SKYNET_CUTOFF):
            # Ignore non-significant events
            return "IGNORE"
        elif isBright(self, PROB_CUTOFF, NS_DIST_CUTOFF, BH_DIST_CUTOFF):
            # Select bright events for follow-up
            if self.significant:  # noqa: SIM108
                # Trigger WAKEUP if significant
                strategy = "GW_RANK_2"
            else:
                # Identical strategy to GW_RANK_2, but no WAKEUP (and lower pointing rank)
                strategy = "GW_RANK_3"
        elif isQuick(self, SELECTION_CONTOUR, TILE_CUTOFF) and isClose(self, DIST_CUTOFF):
            # Non-bright events that we can observe quickly are still worth selecting,
            # as long as they're also within a minimum luminosity distance.
            # We'll only do a lower exposure time, same as the all-sky survey
            strategy = "GW_RANK_4"
        else:
            # Not bright or quick, so just ignore
            return "IGNORE"

        # Now we alter the cadence based on the skymap area, ~how much GOTO can cover in an hour.
        # Roughly 5 mins per tile, so 12 tiles per hour.
        # Ideally we want two epochs of each tile an hour apart. If it's going to take more than
        # an hour to cover the area, then we schedule targets so a follow-up pointing appears
        # at the same rank with a 1 hour delay to it's valid time. Once that's done the normal
        # follow-up pointing appears with a lower rank.
        # However if the skymap is small enough to cover entirely in an hour then we don't want
        # to waste time waiting for the second epoch. So just schedule all the targets to be
        # recreated immediately at a lower rank after they are observed.
        # Ideally this would only consider the visible area, but that's much more complicated!
        if isQuick(self, selection_contour=0.95, tile_cutoff=12):
            return strategy + "_NARROW"
        else:
            return strategy + "_WIDE"

    @property
    def slack_details(self) -> str:  # noqa: PLR0912 PLR0915
        """Get details for Slack messages."""
        msg = ""

        msg += f"Pipeline: {self.pipeline}\n"
        msg += f"Instruments: {self.instruments}\n"
        msg += f"GraceDB page: {self.gracedb_url}\n"

        # Classification info
        far_years = self.far * 60 * 60 * 24 * 365  # convert from /s to /yr
        if far_years > 1:
            msg += f"FAR: ~{far_years:.0f} per year"
        else:
            msg += f"FAR: ~1 per {1 / far_years:.1f} years"
        if self.significant:
            msg += " (significant=True)\n"
        else:
            msg += " (significant=False)\n"
        msg += f"Group: {self.group}\n"
        classification = self.classification
        if classification is not None:
            sorted_classification = sorted(
                classification.keys(),
                key=lambda key: classification[key],
                reverse=True,
            )
            classification_limit = 0.0005  # Only show classifications with >0.05% probability
            class_list = [
                f"{key}:{classification[key]:.1%}"
                for key in sorted_classification
                if classification[key] > classification_limit
            ]
            msg += f"Classification: {', '.join(class_list)}\n"
        elif self.group == "Burst":
            # Burst events aren't classified
            msg += "Classification: N/A\n"
        else:
            msg += "Classification: *UNKNOWN*\n"
        if self.properties is not None:
            msg += f"HasNS: {self.properties['HasNS']:.0%}\n"
            if "HasRemnant" in self.properties:
                msg += f"HasRemnant: {self.properties['HasRemnant']:.0%}\n"
        if self.gwskynet is not None:
            msg += f"GWSkyNet score: {self.gwskynet['score']:.4f}\n"
        else:
            msg += "GWSkyNet score: N/A\n"

        # Skymap info (only if we have downloaded the skymap)
        if self.skymap is not None and self.skymap.header is not None:
            if "distmean" in self.skymap.header:
                distance = self.skymap.header["distmean"]
                distance_error = self.skymap.header["diststd"]
                msg += f"Distance: {distance:.0f}+/-{distance_error:.0f} Mpc\n"
            elif self.group == "Burst":
                # We don't expect a distance for burst events
                msg += "Distance: N/A\n"
            else:
                msg += "Distance: *UNKNOWN*\n"
            area = self.skymap.get_contour_area(0.9)
            msg += f"90% probability area: {area:.0f} sq deg\n"
        else:
            msg += "*NO SKYMAP FOUND*\n"

        # Coincidence info
        if self.external is not None:
            msg += "\n"
            msg += "*External event coincidence detected!*\n"
            msg += f"Source: {self.external['observatory']}\n"
            msg += f"IVORN: {self.external['ivorn']}\n"
            far_years = self.external["time_sky_position_coincidence_far"] * 60 * 60 * 24 * 365
            if far_years > 1:
                msg += f"FAR: ~{far_years:.0f} per year\n"
            else:
                msg += f"FAR: ~1 per {1 / far_years:.1f} years\n"

        return msg

    @property
    def short_details(self) -> str:
        """Get a short one-line summary to include when forwarding Slack messages."""
        msg = f"{self.group}"
        if self.properties is not None and "HasRemnant" in self.properties:
            msg += f" (HasRemnant={self.properties['HasRemnant']:.0%}), "
        else:
            msg += ", "
        if self.skymap is not None and self.skymap.header is not None:
            if "distmean" in self.skymap.header:
                msg += f"{self.skymap.header['distmean']:.0f} Mpc, "
            msg += f"{self.skymap.get_contour_area(0.9):.0f} sq deg, "
        far_years = self.far * 60 * 60 * 24 * 365  # convert from /s to /yr
        if far_years > 1:
            msg += f"FAR: ~{far_years:.0f} per year, "
        else:
            msg += f"FAR: ~1 per {1 / far_years:.1f} years, "
        msg += f"strategy: `{self.strategy}`"
        if self.external is not None:
            msg += "\n*External event coincidence detected!*"
        return msg


class GWRetractionNotice(Notice):
    """A class to represent a Gravitational Wave retraction notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize a GW retraction notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "LVC":
            raise InvalidNoticeError(f'Invalid source for GW notice: "{self.source}"')

        # Event properties
        self.event_type = "GW"
        self.type = "RETRACTION"
        if isinstance(self.message, VOEvent):
            # Classic VOEvent format
            self.event_id = self.top_params["GraceID"]["value"]  # e.g. S190510g
            self.gracedb_url = self.top_params["EventPage"]["value"]
        else:
            # New Kafka format
            self.role = "test" if self.content["superevent_id"].startswith("M") else "observation"
            self.event_id = self.content["superevent_id"]
            self.gracedb_url = self.content["urls"]["gracedb"]

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        return "RETRACTION"

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""
        msg += f"GraceDB page: {self.gracedb_url}\n"
        msg += f"*THIS IS A RETRACTION OF EVENT {self.event_name}*\n"
        return msg


class FermiNotice(Notice):
    """A class to represent a Fermi detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize a Fermi notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "FERMI":
            raise InvalidNoticeError(f'Invalid source for Fermi notice: "{self.source}"')
        self.source = "Fermi"  # For nice formatting

        # Event properties
        self.event_type = "GRB"
        if isinstance(self.message, VOEvent):
            # VOEvent format, get type from the packet ID
            packet_id = int(self.top_params["Packet_Type"]["value"])
            if packet_id == 115:  # noqa: PLR2004
                self.type = "GBM_FIN_POS"
            else:
                msg = f"Unrecognised packet type {packet_id} for Fermi notice"
                raise InvalidNoticeError(msg)
            self.event_id = self.top_params["TrigID"]["value"]
            self.properties = {
                key: self.group_params["Trigger_ID"][key]["value"]
                for key in self.group_params["Trigger_ID"]
                if key != "Long_short"
            }
            try:
                self.duration = self.group_params["Trigger_ID"]["Long_short"]["value"]
            except KeyError:
                # Some don't have the duration
                self.duration = "unknown"

            # Format properties
            for key in self.properties:
                if self.properties[key] == "true":
                    self.properties[key] = True
                elif self.properties[key] == "false":
                    self.properties[key] = False

            # Time and position
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            event_position = event_location["AstroCoords"]["Position2D"]
            self.position = SkyCoord(
                ra=float(event_position["Value2"]["C1"]),
                dec=float(event_position["Value2"]["C2"]),
                unit=event_position["unit"],
            )
            self.position_error = Angle(
                float(event_position["Error2Radius"]), unit=event_position["unit"]
            )
            systematic_error = Angle(5.6, unit="deg")
            self.position_error = Angle(
                np.sqrt(self.position_error**2 + systematic_error**2), unit="deg"
            )
            # Fermi alerts don't include the URL to the HEALPix skymap,
            # because at this stage it might not have been created yet.
            # But we can try and guess it based on the typical format.
            try:
                old_url = self.top_params["LightCurve_URL"]["value"]
                skymap_url = old_url.replace("lc_medres34", "healpix_all")
                self.skymap_url = skymap_url.replace(".gif", ".fit")
            except Exception:
                # Worth a try, fall back to creating our own
                self.skymap_url = None
        else:
            # For now we only process VOEvents
            raise InvalidNoticeError("Fermi notices must be VOEvents")

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        if self.skymap is None:
            # We need the skymap to know the area
            raise ValueError("Cannot determine strategy without skymap")

        # Select based on 1sigma area
        narrow_area_cutoff = 100  # sq deg
        if self.skymap.get_contour_area(0.68) < narrow_area_cutoff:
            return "GRB_FERMI_NARROW"
        else:
            return "GRB_FERMI_WIDE"

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""

        # Classification info
        msg += f"Duration: {self.duration.capitalize()}\n"
        if self.skymap is not None:
            msg += f"1σ probability area: {self.skymap.get_contour_area(0.68):.0f} sq deg\n"
        else:
            msg += "*NO SKYMAP FOUND*\n"

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg


class SwiftNotice(Notice):
    """A class to represent a Swift detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize a Swift notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "SWIFT":
            raise InvalidNoticeError(f'Invalid source for Swift notice: "{self.source}"')
        self.source = "Swift"  # For nice formatting

        # Event properties
        self.event_type = "GRB"
        if isinstance(self.message, VOEvent):
            # VOEvent format, get type from the packet ID
            packet_id = int(self.top_params["Packet_Type"]["value"])
            if packet_id == 61:  # noqa: PLR2004
                self.type = "BAT_GRB_POS"
            else:
                msg = f"Unrecognised packet type {packet_id} for Swift notice"
                raise InvalidNoticeError(msg)
            self.event_id = self.top_params["TrigID"]["value"]
            self.properties = {
                key: self.group_params["Solution_Status"][key]["value"]
                for key in self.group_params["Solution_Status"]
            }
            # Throw out events with no star lock
            if self.properties["StarTrack_Lost_Lock"] == "true":
                raise InvalidNoticeError("Bad Swift notice (no star lock)")

            # Format properties
            for key in self.properties:
                if self.properties[key] == "true":
                    self.properties[key] = True
                elif self.properties[key] == "false":
                    self.properties[key] = False

            # Time and position
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            event_position = event_location["AstroCoords"]["Position2D"]
            self.position = SkyCoord(
                ra=float(event_position["Value2"]["C1"]),
                dec=float(event_position["Value2"]["C2"]),
                unit=event_position["unit"],
            )
            self.position_error = Angle(
                float(event_position["Error2Radius"]), unit=event_position["unit"]
            )
            self.skymap_url = None
        else:
            # For now we only process VOEvents
            raise InvalidNoticeError("Swift notices must be VOEvents")

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        return "GRB_SWIFT"

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg


class GECAMNotice(Notice):
    """A class to represent a GECAM detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize a GECAM notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "GECAM":
            raise InvalidNoticeError(f'Invalid source for GECAM notice: "{self.source}"')

        # Event properties
        self.event_type = "GRB"
        if isinstance(self.message, VOEvent):
            # VOEvent format, get type from the packet ID
            packet_id = int(self.top_params["Packet_Type"]["value"])
            if packet_id == 189:  # noqa: PLR2004
                self.type = "GND"
            else:
                msg = f"Unrecognised packet type {packet_id} for GECAM notice"
                raise InvalidNoticeError(msg)
            self.event_id = self.top_params["Trigger_Number"]["value"]
            self.properties = {"class": self.top_params["SRC_CLASS"]["value"]}
            # Throw out events that aren't GRBs
            if self.properties["class"] != "GRB":
                msg = "GECAM notice is not a GRB ({})".format(self.properties["class"])
                raise InvalidNoticeError(msg)

            # Format properties
            for key in self.properties:
                if self.properties[key] == "true":
                    self.properties[key] = True
                elif self.properties[key] == "false":
                    self.properties[key] = False

            # Time and position
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            event_position = event_location["AstroCoords"]["Position2D"]
            self.position = SkyCoord(
                ra=float(event_position["Value2"]["C1"]),
                dec=float(event_position["Value2"]["C2"]),
                unit=event_position["unit"],
            )
            self.position_error = Angle(
                float(event_position["Error2Radius"]), unit=event_position["unit"]
            )
            self.skymap_url = None
        else:
            # For now we only process VOEvents
            raise InvalidNoticeError("GECAM notices must be VOEvents")

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        return "GRB_OTHER"

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg


class EinsteinProbeNotice(Notice):
    """A class to represent a Einstein Probe detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize a EinsteinProbe notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "EINSTEIN_PROBE":
            raise InvalidNoticeError(f'Invalid source for EinsteinProbe notice: "{self.source}"')
        self.source = "EinsteinProbe"  # For nice formatting

        # Event properties
        self.event_type = "GRB"
        if "$schema" in self.content:
            # Unified GCN format
            self.type = self.content["instrument"]
            if "id" in self.content:
                self.event_id = self.content["id"]
                if isinstance(self.event_id, list):
                    # Why does the schema define this as an array?
                    self.event_id = self.event_id[0]
            else:
                # Initially EP alerts had no IDs, so we just use the trigger time for the name.
                # (see the Notice.event_name property)
                self.event_id = None
            self.properties = {
                "image_energy_range": self.content["image_energy_range"],
                "net_count_rate": self.content["net_count_rate"],
                "image_snr": self.content["image_snr"],
            }

            # Time and position
            self.event_time = Time(self.content["trigger_time"])
            self.position = SkyCoord(ra=self.content["ra"], dec=self.content["dec"], unit="deg")
            self.position_error = Angle(self.content["ra_dec_error"], unit="deg")
            self.skymap_url = None
        else:
            # EP only produces Unified GCN format notices
            raise InvalidNoticeError("EinsteinProbe notices must be VOEvents")

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        return "GRB_SWIFT"

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""

        # Classification info
        msg += f"SNR: {self.properties['image_snr']:.1f}\n"

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg


class SVOMNotice(Notice):
    """A class to represent a SVOM detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:  # noqa: PLR0912
        """Initialize a SVOM notice."""
        super().__init__(payload)

        # Check source
        if self.source.upper() != "FSC":
            raise InvalidNoticeError(f'Invalid source for SVOM notice: "{self.source}"')
        self.source = "SVOM"  # For nice formatting

        # Event properties
        self.event_type = "GRB"
        if isinstance(self.message, VOEvent):
            # VOEvent format, get type from the packet ID
            packet_id = int(self.top_params["Packet_Type"]["value"])
            if packet_id == 201:  # noqa: PLR2004
                self.type = "GRM_TRIGGER"
            elif packet_id == 202:  # noqa: PLR2004
                self.type = "ECLAIRS_WAKEUP"
            else:
                msg = f"Unrecognised packet type {packet_id} for SVOM notice"
                raise InvalidNoticeError(msg)
            self.instrument = self.top_params["Instrument"]["value"]
            self.event_id = self.group_params["Svom_Identifiers"]["Burst_Id"]["value"]
            self.properties = {
                k: v["value"]
                for k, v in self.group_params["Detection_Info"].items()
                if "value" in v
            }

            # Format properties
            for key in self.properties:
                if key == "Triggered_GRDs":
                    # Each digit correspond to one of the 3 GRDs: true means it triggers, false not
                    self.properties[key] = [bool(int(x)) for x in self.properties[key]]
                elif "Time_" in key:
                    self.properties[key] = Time(self.properties[key])
                else:
                    try:
                        self.properties[key] = float(self.properties[key])
                    except ValueError:
                        self.properties[key] = self.properties[key]  # Keep as string

            # Time and position
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            if "Position2D" not in event_location["AstroCoords"]:
                # Throw out events that don't have localisations
                msg = f"SVOM {self.type} notice does not include a position "
                raise InvalidNoticeError(msg)
            event_position = event_location["AstroCoords"]["Position2D"]
            self.position = SkyCoord(
                ra=float(event_position["Value2"]["C1"]),
                dec=float(event_position["Value2"]["C2"]),
                unit=event_position["unit"],
            )
            self.position_error = Angle(
                float(event_position["Error2Radius"]), unit=event_position["unit"]
            )
            if self.position_error.value == -1:
                # Early GRM notices haven't included error values since it's still being calibrated.
                # For now we'll just assume a 10 degree large error region (radius=5),
                # since that's what's given on the NASA GCN page.
                self.position_error = Angle(5 * u.deg)
            self.skymap_url = None
        else:
            # For now we only process VOEvents
            raise InvalidNoticeError("SVOM notices must be VOEvents")

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        if self.instrument == "ECLAIRs":
            # ECLAIRs has a narrow field of view, so we use the Swift strategy
            return "GRB_SWIFT"
        elif self.instrument == "GRM":
            # GRM has a wider field of view, so match the wide Fermi strategy
            return "GRB_FERMI_WIDE"
        else:
            raise ValueError(f"Unknown SVOM instrument: {self.instrument}")

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""
        msg += f"Instrument: {self.instrument}\n"

        # Classification info
        msg += f"SNR: {self.properties['SNR']:.1f}\n"

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg


class IceCubeNotice(Notice):
    """A class to represent an IceCube neutrino (NU) detection notice."""

    def __init__(self, payload: AvroBlob | JSONBlob | VOEvent) -> None:
        """Initialize an IceCube notice."""
        super().__init__(payload)

        # Check source
        # Note IceCube uses 'AMON' as the source for all notices
        if self.source.upper() != "AMON":
            raise InvalidNoticeError(f'Invalid source for IceCube notice: "{self.source}"')
        self.source = "IceCube"  # For nice formatting

        # Event properties
        self.event_type = "NU"
        if isinstance(self.message, VOEvent):
            # VOEvent format, get type from the packet ID
            packet_id = int(self.top_params["Packet_Type"]["value"])
            if packet_id == 173:  # noqa: PLR2004
                self.type = "ASTROTRACK_GOLD"
            elif packet_id == 174:  # noqa: PLR2004
                self.type = "ASTROTRACK_BRONZE"
            elif packet_id == 176:  # noqa: PLR2004
                self.type = "CASCADE"
            else:
                msg = f"Unrecognised Neutrino packet type {packet_id} for source={self.source}"
                raise InvalidNoticeError(msg)
            self.event_id = self.top_params["AMON_ID"]["value"]
            self.signalness = float(self.top_params["signalness"]["value"])
            self.far = float(self.top_params["FAR"]["value"])

            # Time and position
            event_location = self.message.WhereWhen["ObsDataLocation"]["ObservationLocation"]
            event_time = event_location["AstroCoords"]["Time"]["TimeInstant"]["ISOTime"]
            self.event_time = Time(event_time)
            event_position = event_location["AstroCoords"]["Position2D"]
            self.position = SkyCoord(
                ra=float(event_position["Value2"]["C1"]),
                dec=float(event_position["Value2"]["C2"]),
                unit=event_position["unit"],
            )
            self.position_error = Angle(
                float(event_position["Error2Radius"]), unit=event_position["unit"]
            )
            if self.type != "CASCADE":
                # Systematic error for cascade events is 0
                systematic_error = Angle(0.2, unit="deg")
                self.position_error = Angle(
                    np.sqrt(self.position_error**2 + systematic_error**2), unit="deg"
                )

        # Get skymap URL
        if "skymap_fits" in self.top_params:
            self.skymap_url = self.top_params["skymap_fits"]["value"]
        else:
            self.skymap_url = None

    @property
    def strategy(self) -> str:
        """Get the observing strategy key."""
        if not hasattr(self, "_strategy"):
            self._strategy = self.get_strategy()
        return self._strategy

    @strategy.setter
    def strategy(self, value: str) -> None:
        """Override the default observing strategy key."""
        self._strategy = value

    def get_strategy(self) -> str:
        """Get the observing strategy key."""
        if self.type == "ASTROTRACK_GOLD":
            return "NU_ICECUBE_GOLD"
        elif self.type == "ASTROTRACK_BRONZE":
            return "NU_ICECUBE_BRONZE"
        elif self.type == "CASCADE":
            return "NU_ICECUBE_CASCADE"
        else:
            msg = f"Cannot determine observing strategy for {self.source} {self.type} notice"
            raise ValueError(msg)

    @property
    def slack_details(self) -> str:
        """Get details for Slack messages."""
        msg = ""

        # Classification info
        msg += f"Signalness: {self.signalness:.0%} probability to be astrophysical in origin\n"
        msg += f"FAR: ~1 per {1 / self.far:.1f} yrs\n"

        # Position info
        if self.position is not None:
            msg += f"Position: {self.position.to_string('hmsdms')} ({self.position.to_string()})\n"
            msg += f"Position error: {self.position_error:.3f}\n"
        else:
            msg += "*NO POSITION FOUND*\n"

        return msg
