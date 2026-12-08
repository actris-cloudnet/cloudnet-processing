import dataclasses
import datetime
import gzip
import itertools
import logging
import math
import re
import shutil
import tarfile
from collections import defaultdict
from pathlib import Path
from typing import Literal, NoReturn
from uuid import UUID

import doppy
import netCDF4
import numpy as np
from cloudnet_api_client import CloudnetAPIError
from cloudnetpy.instruments import (
    basta2nc,
    bowtie2nc,
    ceilo2nc,
    copernicus2nc,
    fd12p2nc,
    galileo2nc,
    hatpro2l1c,
    hatpro2nc,
    instruments,
    mira2nc,
    mrr2nc,
    parsivel2nc,
    pollyxt2nc,
    radiometrics2nc,
    rain_e_h32nc,
    rd802nc,
    rpg2nc,
    thies2nc,
    wr2nc,
    ws2nc,
)
from cloudnetpy.utils import is_timestamp
from requests.exceptions import HTTPError

from processing import concat_wrapper, harmonizer
from processing.harmonizer.rain_gauge import pluvio2nc
from processing.processor import InstrumentParams, Processor
from processing.utils import RawDataMissingError, Uuid, unzip_gz_file


class ProcessInstrument:
    def __init__(
        self,
        directory: Path,
        params: InstrumentParams,
        uuid: Uuid,
        processor: Processor,
        latitude: float,
        longitude: float,
        altitude: int,
    ) -> None:
        self.output_path = directory / "output.nc"
        self.daily_path = directory / "daily.nc"
        self.raw_dir = directory / "raw"
        self.raw_dir.mkdir()
        self.uuid = uuid
        self.params = params
        self.processor = processor
        self.site_meta = {
            "name": params.site.human_readable_name,
            "latitude": latitude,
            "longitude": longitude,
            "altitude": altitude,
        }
        self._kwargs = self._get_kwargs()
        self._args = self._get_args()

    def _get_args(self) -> tuple:
        return self.output_path, self.site_meta

    def _get_kwargs(self) -> dict:
        return {"uuid": self.uuid.volatile, "date": self.params.date}

    def _get_payload_for_nc_file_augmenter(self, full_path: Path | list[Path]) -> dict:
        if isinstance(full_path, list):
            assert len(full_path) == 1
            full_path = full_path[0]
        return {
            "site_name": self.params.site.id,
            "date": self.params.date,
            "site_meta": self.site_meta,
            "full_path": full_path,
            "output_path": self.output_path,
            "uuid": self.uuid.volatile,
            "instrument": self.params.instrument,
        }

    def download_instrument(
        self,
        include_pattern: str | None = None,
        largest_only: bool = False,
        exclude_pattern: str | None = None,
        include_tag_subset: set[str] | None = None,
        exclude_tag_subset: set[str] | None = None,
        date: datetime.date | tuple[datetime.date, datetime.date] | None = None,
        allow_empty: bool = False,
        filename_prefix: set[str] | str | None = None,
        filename_suffix: set[str] | str | None = None,
        subdir: str | None = None,
        time_offset: datetime.timedelta | None = None,
    ) -> tuple[list[Path], list[UUID]]:
        directory = self.raw_dir
        if subdir is not None:
            directory = directory / subdir
            directory.mkdir(parents=True, exist_ok=True)
        return self.processor.download_instrument(
            site_id=self.params.site.id,
            date=self.params.date if date is None else date,
            instrument_id=self.params.instrument.instrument_id,
            instrument_pid=self.params.instrument.pid,
            directory=directory,
            include_pattern=include_pattern,
            largest_only=largest_only,
            exclude_pattern=exclude_pattern,
            include_tag_subset=include_tag_subset,
            exclude_tag_subset=exclude_tag_subset,
            allow_empty=allow_empty,
            filename_prefix=filename_prefix,
            filename_suffix=filename_suffix,
            time_offset=time_offset,
        )

    def _get_time_offset(
        self, date: datetime.date | None = None
    ) -> datetime.timedelta | None:
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, date or self.params.date
            )
            if "time_offset" in calibration["data"]:
                return datetime.timedelta(minutes=calibration["data"]["time_offset"])
        except CloudnetAPIError:
            pass
        return None


class ProcessRadar(ProcessInstrument):
    def process_rpg_fmcw_94(self) -> None:
        if self.params.site.id == "rv-meteor":
            full_paths, self.uuid.raw = self.download_instrument()
            concat_wrapper.concat_netcdf_files(
                full_paths, self.params.date, self.daily_path
            )
            self.uuid.product = bowtie2nc(self.daily_path, *self._args, **self._kwargs)
        else:
            full_paths, raw_uuids = self.download_instrument(
                include_pattern=r"zen.*\.lv1(\.gz)?$"
            )
            if self.params.site.id == "snaefellsnes":
                paths_previous, uuids_previous = self._rpg_boundary_hours(
                    self.params.date
                )
                full_paths.extend(paths_previous)
                raw_uuids.extend(uuids_previous)
            full_paths = _unzip_gz_files(full_paths)
            self.uuid.product, valid_full_paths = rpg2nc(
                self.raw_dir, *self._args, **self._kwargs
            )
            self.uuid.raw = _get_valid_uuids(raw_uuids, full_paths, valid_full_paths)

    def process_rpg_fmcw_35(self) -> None:
        self.process_rpg_fmcw_94()

    def process_mira_10(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths = _unzip_gz_files(full_paths)
        for key in ("azimuth_offset", "zenith_angle", "zenith_offset", "snr_limit"):
            self._add_calibration(key)
        output_filename, site_meta = self._args
        site_meta["model"] = "mira-10"
        self.uuid.product = mira2nc(
            full_paths,
            output_filename,
            site_meta,
            **self._kwargs,
        )

    def process_mira_35(self) -> None:
        if self.params.site.id == "lindenberg" and self.params.date < datetime.date(
            2007, 1, 1
        ):
            full_path, self.uuid.raw = self.download_instrument(
                filename_suffix=".nc.gz", largest_only=True
            )
            full_path = _unzip_gz_files(full_path)
            data = self._get_payload_for_nc_file_augmenter(full_path)
            self.uuid.product = harmonizer.harmonize_mira_file(data)
            return
        full_paths, self.uuid.raw = self.download_instrument(
            filename_suffix={".znc", ".znc.gz", ".znc.tar.gz"},
            allow_empty=True,
            exclude_pattern=r"[a-z]+\.znc",
        )
        if not full_paths:
            full_paths, self.uuid.raw = self.download_instrument(
                include_pattern=r"\.mmclx(\.\d+)?(\.gz)?$"
            )
            if self.params.site.id == "chilbolton":
                # 2021-2022 30 min of data in previous day
                previous_date = self.params.date - datetime.timedelta(days=1)
                prefix = f"{previous_date.strftime('%Y%m%d')}_23"
                paths_previous, uuids_previous = self.download_instrument(
                    date=previous_date, filename_prefix=prefix, allow_empty=True
                )
                full_paths.extend(paths_previous)
                self.uuid.raw.extend(uuids_previous)

        full_paths = _unzip_gz_files(full_paths)
        for key in (
            "azimuth_offset",
            "zenith_angle",
            "zenith_offset",
            "snr_limit",
            "range_correction_factor",
            "radar_constant",
        ):
            self._add_calibration(key)
        output_filename, site_meta = self._args
        if self.params.instrument.model == "METEK MIRA-35":
            site_meta["model"] = "mira-35"
        elif self.params.instrument.model == "METEK MIRA-35S":
            site_meta["model"] = "mira-35s"
        elif self.params.instrument.model == "METEK MIRA-35C":
            site_meta["model"] = "mira-35c"
        else:
            msg = f"Invalid model: {self.params.instrument.model}"
            raise ValueError(msg)
        self.uuid.product = mira2nc(
            full_paths,
            output_filename,
            site_meta,
            **self._kwargs,
        )

    def process_basta(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        concat_wrapper.concat_netcdf_files(
            full_paths, self.params.date, self.daily_path
        )
        self.uuid.product = basta2nc(self.daily_path, *self._args, **self._kwargs)

    def process_copernicus(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        self._add_calibration("range_offset", 0)
        self._add_calibration("Zh_offset", 0)
        self.uuid.product = copernicus2nc(self.raw_dir, *self._args, **self._kwargs)

    def process_galileo(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        self.uuid.product = galileo2nc(self.raw_dir, *self._args, **self._kwargs)

    def _add_calibration(
        self,
        key: str,
        default_value: str | float | None = None,
        api_key: str | None = None,
    ) -> None:
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
        except CloudnetAPIError:
            return
        data = calibration["data"]
        self.site_meta[key] = data.get(api_key or key, default_value)

    def _rpg_boundary_hours(self, date: datetime.date) -> tuple[list[Path], list[UUID]]:
        yesterday = date - datetime.timedelta(days=1)
        return self.download_instrument(
            date=yesterday,
            include_pattern=rf"{yesterday:%y%m%d}_23\d{{4}}_.*zen.*\.lv1(\.gz)?$",
            allow_empty=True,
        )


class ProcessDopplerLidarWind(ProcessInstrument):
    def process_halo_doppler_lidar(self) -> None:
        time_offset = self._get_time_offset()
        full_paths, self.uuid.raw = self.download_instrument(
            include_pattern=r".*\.hpl",
            exclude_pattern=r"Stare.*",
            exclude_tag_subset={"cross"},
            time_offset=time_offset,
        )
        try:
            options = self._calibration_options()
            wind = doppy.product.Wind.from_halo_data(data=full_paths, options=options)
        except doppy.exceptions.NoDataError as err:
            raise RawDataMissingError(str(err))
        _doppy_wind_to_nc(wind, self.daily_path, self.params.date, options, time_offset)
        data = self._get_payload_for_nc_file_augmenter(self.daily_path)
        if options is not None and options.azimuth_offset_deg is not None:
            data["azimuth_offset_deg"] = options.azimuth_offset_deg
        self.uuid.product = harmonizer.harmonize_doppler_lidar_wind_file(
            data, instruments.HALO
        )

    def process_wls100s(self) -> NoReturn:
        raise NotImplementedError()

    def process_wls200s(self) -> None:
        self._process_windcube(instruments.WINDCUBE_WLS200S)

    def process_wls400s(self) -> None:
        self._process_windcube(instruments.WINDCUBE_WLS400S)

    def process_wls70(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument(include_pattern=r".*\.rtd")
        try:
            options = self._calibration_options()
            wind = doppy.product.Wind.from_wls70_data(data=full_paths, options=options)
        except doppy.exceptions.NoDataError as err:
            raise RawDataMissingError(str(err))
        _doppy_wls70_wind_to_nc(wind, self.daily_path, options)
        data = self._get_payload_for_nc_file_augmenter(self.daily_path)
        if options is not None and options.azimuth_offset_deg is not None:
            data["azimuth_offset_deg"] = options.azimuth_offset_deg
        self.uuid.product = harmonizer.harmonize_doppler_lidar_wind_file(
            data, instruments.WINDCUBE_WLS70
        )

    def _process_windcube(self, instrument: instruments.Instrument) -> None:
        file_groups = defaultdict(list)
        full_paths, self.uuid.raw = self.download_instrument(
            include_pattern=r".*(vad)|(dbs).*\.nc.*",
        )
        full_paths = _unzip_gz_files(full_paths)
        vad_paths = [p for p in full_paths if re.match(r".*_vad_(.*)\.nc\.*", p.name)]
        if vad_paths:
            group_pattern = re.compile(r".*_vad_(.*)\.nc\.*")
        else:
            group_pattern = re.compile(r".*_dbs_(.*)\.nc\.*")
        for path, uuid in zip(full_paths, self.uuid.raw):
            if match := group_pattern.match(path.name):
                file_groups[match.group(1)].append((path, uuid))
        if not file_groups:
            raise RawDataMissingError("No valid files found in the download.")

        try:
            options = self._calibration_options()
            try:
                # try first with files with all subgroups
                all_grouped_files = list(itertools.chain(*file_groups.values()))
                all_paths, self.uuid.raw = zip(*all_grouped_files)  # type: ignore
                wind = doppy.product.Wind.from_windcube_data(
                    data=all_paths, options=options
                )
            except ValueError:
                group_with_most_files = max(
                    file_groups, key=lambda k: len(file_groups[k])
                )
                full_paths, self.uuid.raw = zip(*file_groups[group_with_most_files])  # type: ignore
                wind = doppy.product.Wind.from_windcube_data(
                    data=full_paths, options=options
                )
        except doppy.exceptions.NoDataError as err:
            raise RawDataMissingError(str(err))
        _doppy_wind_to_nc(wind, self.daily_path, self.params.date, options)
        data = self._get_payload_for_nc_file_augmenter(self.daily_path)
        if options is not None and options.azimuth_offset_deg is not None:
            data["azimuth_offset_deg"] = options.azimuth_offset_deg
        self.uuid.product = harmonizer.harmonize_doppler_lidar_wind_file(
            data, instrument
        )

    def _calibration_options(self) -> doppy.product.WindOptions | None:
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
            azimuth_offset = (
                calibration.get("data", {}).get("azimuth_offset")
                if calibration
                else None
            )
        except CloudnetAPIError:
            return None
        return (
            doppy.product.WindOptions(azimuth_offset_deg=float(azimuth_offset))
            if azimuth_offset
            else None
        )


class ProcessDopplerLidar(ProcessInstrument):
    def process_halo_doppler_lidar(self) -> None:
        time_offset = self._get_time_offset()
        # Co files either have "co" tag or no tags at all.
        full_paths_co, raw_uuids_co = self.download_instrument(
            filename_prefix="Stare",
            filename_suffix=".hpl",
            exclude_tag_subset={"cross"},
            subdir="co",
            time_offset=time_offset,
        )
        # Cross files should always have "cross" tag.
        full_paths_cross, raw_uuids_cross = self.download_instrument(
            filename_prefix="Stare",
            filename_suffix=".hpl",
            include_tag_subset={"cross"},
            allow_empty=True,
            subdir="cross",
            time_offset=time_offset,
        )
        # Background files usually have no tags or "co" tag. Sometimes they have
        # "co" and "cross" tags randomly because the instrument may save the
        # files like this.
        full_paths_bg, _ = self.download_instrument(
            filename_prefix="Background",
            filename_suffix=".txt",
            date=(
                self.params.date - datetime.timedelta(days=1),
                self.params.date + datetime.timedelta(days=1),
            ),
            subdir="bg",
        )
        self.uuid.raw = raw_uuids_co + raw_uuids_cross

        noise_mask_method = self._noise_mask_method()
        stare: doppy.product.Stare | doppy.product.StareDepol
        try:
            stare = doppy.product.Stare.from_halo_data(
                data=full_paths_co,
                data_bg=full_paths_bg,
                noise_mask_method=noise_mask_method,
            )
            if full_paths_cross:
                stare_cross = doppy.product.Stare.from_halo_data(
                    data=full_paths_cross,
                    data_bg=full_paths_bg,
                    noise_mask_method=noise_mask_method,
                )
                stare = doppy.product.StareDepol(stare, stare_cross)
        except doppy.exceptions.NoDataError as err:
            raise RawDataMissingError(str(err))

        _doppy_stare_to_nc(stare, self.daily_path, self.params.date, time_offset)
        data = self._get_payload_for_nc_file_augmenter(self.daily_path)
        self.uuid.product = harmonizer.harmonize_doppler_lidar_stare_file(
            data, instruments.HALO
        )

    def process_wls100s(self) -> NoReturn:
        raise NotImplementedError()

    def process_wls200s(self) -> None:
        self._process_windcube(instruments.WINDCUBE_WLS200S)

    def process_wls400s(self) -> None:
        self._process_windcube(instruments.WINDCUBE_WLS400S)

    def process_wls70(self) -> NoReturn:
        raise NotImplementedError()

    def _process_windcube(self, instrument: instruments.Instrument) -> None:
        file_groups = defaultdict(list)
        full_paths, self.uuid.raw = self.download_instrument(
            include_pattern=r".*fixed.*\.nc(\..+)?"
        )
        full_paths = _unzip_gz_files(full_paths)

        try:
            # Try to process all "fixed" files at once.
            stare = doppy.product.Stare.from_windcube_data(full_paths)
        except doppy.exceptions.NoDataError as err:
            raise RawDataMissingError(str(err))
        except ValueError:
            # If processing all files fails, try to process individual groups
            # (e.g. "fixed_1633_75m"), starting from the group with most files.
            group_pattern = re.compile(r".+_fixed_(.+)\.nc(?:\..+)?")
            for path, uuid in zip(full_paths, self.uuid.raw):
                if match := group_pattern.match(path.name):
                    file_groups[match.group(1)].append((path, uuid))
            groups_by_size = sorted(
                file_groups, key=lambda k: (len(file_groups[k]), k), reverse=True
            )
            for i, group in enumerate(groups_by_size):
                is_last_group = i == len(groups_by_size) - 1
                try:
                    full_paths, self.uuid.raw = zip(*file_groups[group])  # type: ignore
                    stare = doppy.product.Stare.from_windcube_data(full_paths)
                    threshold = 15
                    zenith_angle = 90 - np.median(stare.elevation)
                    if zenith_angle > threshold:
                        raise ValueError(f"Invalid zenith angle {zenith_angle}")
                    break
                except doppy.exceptions.NoDataError as err:
                    if is_last_group:
                        raise RawDataMissingError(str(err))
                except ValueError:
                    if is_last_group:
                        raise

        _doppy_stare_to_nc(stare, self.daily_path, self.params.date)
        data = self._get_payload_for_nc_file_augmenter(self.daily_path)
        self.uuid.product = harmonizer.harmonize_doppler_lidar_stare_file(
            data, instrument
        )

    def _noise_mask_method(self) -> doppy.options.NoiseMaskMethod:
        default = doppy.options.NoiseMaskMethod.INTENSITY_AND_VELOCITY
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
        except CloudnetAPIError:
            return default
        value = (
            calibration.get("data", {}).get("noise_mask_method")
            if calibration
            else None
        )
        if value is None:
            return default
        return doppy.options.NoiseMaskMethod(value)


class ProcessLidar(ProcessInstrument):
    def process_cs135(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths.sort()
        _concatenate_text_files(full_paths, self.daily_path)
        self._call_ceilo2nc("cs135")

    def process_chm15k(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths = _unzip_gz_files(full_paths)
        calibration = self._fetch_ceilo_calibration()
        site_meta = self.site_meta | calibration
        site_meta["model"] = "chm15k"
        self.uuid.product = ceilo2nc(
            full_paths,  # type: ignore[arg-type]
            self.output_path,
            site_meta=site_meta,
            uuid=self.uuid.volatile,
            date=self.params.date,
        )

    def process_chm15kx(self) -> None:
        self.process_chm15k()

    def process_ct25k(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths.sort()
        full_paths = _unzip_gz_files(full_paths)
        _concatenate_text_files(full_paths, self.daily_path)
        self._call_ceilo2nc("ct25k")

    def process_halo_doppler_lidar_calibrated(self) -> None:
        full_path, self.uuid.raw = self.download_instrument(largest_only=True)
        data = self._get_payload_for_nc_file_augmenter(full_path)
        self.uuid.product = harmonizer.harmonize_halo_calibrated_file(data)

    def process_pollyxt(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        calibration = self._fetch_pollyxt_calibration()
        site_meta = self.site_meta | calibration
        self.uuid.product = pollyxt2nc(
            self.raw_dir,
            self.output_path,
            site_meta=site_meta,
            uuid=self.uuid.volatile,
            date=self.params.date,
        )

    def process_minimpl(self) -> NoReturn:
        raise NotImplementedError()

    def process_ld40(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths = _unzip_gz_files(full_paths)
        calibration = self._fetch_ceilo_calibration()
        site_meta = self.site_meta | calibration
        site_meta["model"] = "ld40"
        self.uuid.product = ceilo2nc(
            full_paths,  # type: ignore[arg-type]
            self.output_path,
            site_meta=site_meta,
            uuid=self.uuid.volatile,
            date=self.params.date,
        )

    def process_cl31(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths.sort()
        _concatenate_text_files(full_paths, self.daily_path)
        self._call_ceilo2nc("cl31")

    def process_cl51(self) -> None:
        time_offset = self._get_time_offset()
        full_paths, self.uuid.raw = self.download_instrument(time_offset=time_offset)
        full_paths.sort()
        _concatenate_text_files(full_paths, self.daily_path)
        if time_offset is not None:
            logging.info(
                "Shifting timestamps to UTC by %d minutes",
                time_offset / datetime.timedelta(minutes=1),
            )
            _fix_cl51_timestamps(self.daily_path, time_offset)
        self._call_ceilo2nc("cl51")

    def process_cl61d(self) -> None:
        current_offset = self._get_time_offset(self.params.date)
        full_paths, raw_uuids = self.download_instrument(
            exclude_pattern="clu-generated"
        )
        _apply_cl61d_time_offset(full_paths, current_offset)
        previous_date = self.params.date - datetime.timedelta(days=1)
        previous_offset = self._get_time_offset(previous_date)
        n_hours_previous = _cl61d_boundary_hours(
            current_offset, previous_offset, direction="previous"
        )
        if n_hours_previous > 0:
            paths_previous, uuids_previous = self._download_cl61d_boundary(
                previous_date, n_hours_previous, direction="previous"
            )
            _apply_cl61d_time_offset(paths_previous, previous_offset)
            full_paths.extend(paths_previous)
            raw_uuids.extend(uuids_previous)
        next_date = self.params.date + datetime.timedelta(days=1)
        next_offset = self._get_time_offset(next_date)
        n_hours_next = _cl61d_boundary_hours(
            current_offset, next_offset, direction="next"
        )
        if n_hours_next > 0:
            paths_next, uuids_next = self._download_cl61d_boundary(
                next_date, n_hours_next, direction="next"
            )
            _apply_cl61d_time_offset(paths_next, next_offset)
            full_paths.extend(paths_next)
            raw_uuids.extend(uuids_next)
        variables = ["x_pol", "p_pol", "beta_att", "time", "tilt_angle"]
        try:
            valid_full_paths = concat_wrapper.concat_netcdf_files(
                full_paths,
                self.params.date,
                self.daily_path,
                variables=variables,
            )
        except KeyError:
            valid_full_paths = concat_wrapper.concat_netcdf_files(
                full_paths,
                self.params.date,
                self.daily_path,
                concat_dimension="profile",
                variables=variables,
            )
        if not valid_full_paths:
            raise RawDataMissingError()
        self._call_ceilo2nc("cl61d")
        self.uuid.raw = _get_valid_uuids(raw_uuids, full_paths, valid_full_paths)

    def _download_cl61d_boundary(
        self,
        date: datetime.date,
        n_hours: int,
        direction: Literal["previous", "next"],
    ) -> tuple[list[Path], list[UUID]]:
        if direction == "previous":
            hour_pattern = "|".join(f"{23 - i:02d}" for i in range(n_hours))
        else:
            hour_pattern = "|".join(f"{i:02d}" for i in range(n_hours))
        paths, uuids = self.download_instrument(
            date=date,
            include_pattern=f"_{date.strftime('%Y%m%d')}_({hour_pattern})",
            exclude_pattern="clu-generated",
            allow_empty=True,
        )
        if paths:
            return paths, uuids
        # Fallback for files without hour in filename (e.g. daily files)
        return self.download_instrument(
            date=date,
            exclude_pattern="clu-generated",
            allow_empty=True,
        )

    def process_da10(self) -> None:
        full_paths, raw_uuids = self.download_instrument(include_pattern="ABS")
        valid_full_paths = concat_wrapper.concat_netcdf_files(
            full_paths,
            self.params.date,
            self.daily_path,
        )
        if not valid_full_paths:
            raise RawDataMissingError()
        self._call_ceilo2nc("da10")
        self.uuid.raw = _get_valid_uuids(raw_uuids, full_paths, valid_full_paths)

    def _call_ceilo2nc(self, model: str) -> None:
        calibration = self._fetch_ceilo_calibration()
        site_meta = self.site_meta | calibration
        site_meta["model"] = model
        self.uuid.product = ceilo2nc(
            self.daily_path,
            self.output_path,
            site_meta=site_meta,
            uuid=self.uuid.volatile,
            date=self.params.date,
        )

    def _fetch_ceilo_calibration(self) -> dict:
        output: dict = {}
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
        except CloudnetAPIError:
            return output
        if "calibration_factor" in calibration["data"]:
            output["calibration_factor"] = float(
                calibration["data"]["calibration_factor"]
            )
        if "range_corrected" in calibration["data"]:
            output["range_corrected"] = calibration["data"]["range_corrected"]
        return output

    def _fetch_pollyxt_calibration(self) -> dict:
        output = {"snr_limit": 25.0}
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
        except CloudnetAPIError:
            return output
        if "snr_limit" in calibration["data"]:
            output["snr_limit"] = float(calibration["data"]["snr_limit"])
        return output


class ProcessMwrL1c(ProcessInstrument):
    def process_hatpro(self) -> None:
        self._process_rpg("hatpro")

    def process_lhatpro(self) -> None:
        self._process_rpg("lhatpro")

    def process_lhumpro(self) -> None:
        self._process_rpg("lhumpro_u90")

    def _process_rpg(
        self, instrument_type: Literal["hatpro", "lhatpro", "lhumpro_u90"]
    ) -> None:
        calibration = self._get_calibration_data()
        full_paths, self.uuid.raw = self.download_instrument(
            include_pattern=r"\.(brt|hkd|met|irt|blb|bls)$",
            exclude_pattern=r"2DSCAN|elscan",
            time_offset=calibration.get("time_offset"),
        )
        if self.params.site.id == "snaefellsnes":
            paths_previous, uuids_previous = self._hatpro_boundary_hours(
                self.params.date
            )
            full_paths.extend(paths_previous)
            self.uuid.raw.extend(uuids_previous)
        output_filename, site_meta = self._args

        site_meta = {**site_meta, **calibration}
        lidar_file, lidar_uuid = self._get_lidar_file()

        self.uuid.product = hatpro2l1c(
            self.raw_dir,
            output_filename,
            site_meta,
            instrument_type=instrument_type,
            lidar_file=lidar_file,
            **self._kwargs,
        )

        if lidar_file is not None:
            with netCDF4.Dataset(output_filename, "r+") as nc:
                nc.setncattr("source_file_uuids", str(lidar_uuid))

    def _get_calibration_data(self) -> dict:
        payload = {
            "date": self.params.date,
            "instrumentPid": self.params.instrument.pid,
        }
        try:
            res = self.processor.md_api.get("api/calibration", payload)
        except HTTPError as e:
            if e.response.status_code == 404:
                raise RawDataMissingError("Skipping due to missing calibration")
        data = res["data"]
        data["coefficientLinks"], data["coefficientFiles"] = self._get_coefficients(
            data
        )
        if "time_offset" in data:
            data["time_offset"] = datetime.timedelta(minutes=data["time_offset"])
        return data

    def _get_coefficients(self, calibration: dict) -> tuple[list[str], list[Path]]:
        if "retrieval_coefficients" not in calibration:
            raise RawDataMissingError("No retrieval coefficients specified")
        for item in calibration["retrieval_coefficients"]:
            if self.params.site.id not in item["sites"]:
                continue
            coeff_links = item["links"]
            coeff_paths = []
            for link in coeff_links:
                filename = link.split("/")[-1]
                full_path = self.raw_dir / filename
                with open(full_path, "wb") as f:
                    res = self.processor.md_api.session.get(link)
                    res.raise_for_status()
                    f.write(res.content)
                coeff_paths.append(full_path)
            return coeff_links, coeff_paths
        msg = f"No retrieval coefficients found for site {self.params.site.id}"
        raise RawDataMissingError(msg)

    def _get_lidar_file(self) -> tuple[Path | None, UUID | None]:
        lidar_file = self.processor.find_optimal_lidar(self.params)
        if lidar_file:
            return self.processor.client.download([lidar_file], self.raw_dir)[
                0
            ], lidar_file.uuid
        return None, None

    def _hatpro_boundary_hours(
        self, date: datetime.date
    ) -> tuple[list[Path], list[UUID]]:
        yesterday = date - datetime.timedelta(days=1)
        return self.download_instrument(
            date=yesterday,
            include_pattern=rf"{yesterday:%y%m%d}_23\d{{4}}\.(brt|hkd|met|irt|blb|bls)$",
            exclude_pattern=r"2DSCAN|elscan",
            allow_empty=True,
        )


class ProcessMwr(ProcessInstrument):
    def process_hatpro(self) -> None:
        self._process_rpg("hatpro")

    def process_lhatpro(self) -> None:
        self._process_rpg("lhatpro")

    def process_lhumpro(self) -> None:
        self._process_rpg("lhumpro_u90")

    def process_radiometrics(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument(
            filename_suffix=".gz", allow_empty=True
        )
        if full_paths:
            _unzip_gz_files(full_paths)
        else:
            full_paths, self.uuid.raw = self.download_instrument()
        self.uuid.product = radiometrics2nc(self.raw_dir, *self._args, **self._kwargs)

    def _process_rpg(
        self, instrument_type: Literal["hatpro", "lhatpro", "lhumpro_u90"]
    ) -> None:
        try:
            full_paths, raw_uuids = self.download_instrument(
                include_pattern=r"\.(lwp|iwv)$",
                exclude_pattern=r"2DSCAN",
            )
            if self.params.site.id == "snaefellsnes":
                paths_previous, uuids_previous = self._hatpro_boundary_hours(
                    self.params.date
                )
                full_paths.extend(paths_previous)
                raw_uuids.extend(uuids_previous)
            kwargs = {**self._kwargs, "instrument_type": instrument_type}
            self.uuid.product, valid_full_paths = hatpro2nc(
                self.raw_dir,
                *self._args,
                **kwargs,
            )

        except RawDataMissingError:
            full_paths, raw_uuids = self.download_instrument(
                include_pattern="(ufs_l2a.nc$|clwvi.*.nc$|.lwp.*.nc$)"
            )
            valid_full_paths = concat_wrapper.concat_netcdf_files(
                full_paths, self.params.date, self.daily_path
            )
            data = self._get_payload_for_nc_file_augmenter(self.daily_path)
            self.uuid.product = harmonizer.harmonize_hatpro_file(data)
        self.uuid.raw = _get_valid_uuids(raw_uuids, full_paths, valid_full_paths)

    def _hatpro_boundary_hours(
        self, date: datetime.date
    ) -> tuple[list[Path], list[UUID]]:
        yesterday = date - datetime.timedelta(days=1)
        return self.download_instrument(
            date=yesterday,
            include_pattern=rf"{yesterday:%y%m%d}_23\d{{4}}\.(lwp|iwv)$",
            exclude_pattern=r"2DSCAN",
            allow_empty=True,
        )


class ProcessDisdrometer(ProcessInstrument):
    def process_parsivel(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        calibration = self._fetch_parsivel_calibration()
        kwargs = {
            **self._kwargs,
            "telegram": calibration.get("telegram"),
            "field_separator": calibration.get("field_separator", ";"),
            "decimal_separator": calibration.get("decimal_separator", ","),
        }
        # Add missing semicolon between timestamp and serial number (450416)
        if self.params.site.id == "norunda":
            for path in full_paths:
                text = path.read_bytes()
                new_text = re.sub(
                    rb"^(\d{14}\.\d{3})450416;",
                    rb"\1;450416;",
                    text,
                    flags=re.MULTILINE,
                )
                path.write_bytes(new_text)
        # Fix Jülich files.
        if self.params.instrument.uuid == "27837d00-b6af-4e90-baa0-f670f31abcd0":
            for path in full_paths:
                with open(path, "rb+") as f:
                    lines = []
                    for line in f:
                        # Support timestamp within angle brackets.
                        line = re.sub(rb"<(\d{14}\.\d{3})>", rb"\1;", line)

                        # Line starts with timestamp but also contains
                        # another timestamp at random location.
                        m = re.match(rb"\d{8}\d{6}\.\d{3};", line)
                        if m is not None:
                            line = line[:8] + re.sub(
                                line[:8] + rb"\d{6}\.\d{3};", b"", line[8:]
                            )
                        lines.append(line)

                    f.seek(0)
                    f.truncate()
                    f.writelines(lines)
        self.uuid.product = parsivel2nc(full_paths, *self._args, **kwargs)

    def process_thies_lnm(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths.sort()
        full_paths = _unzip_gz_files(full_paths)
        _concatenate_text_files(full_paths, self.daily_path)
        site_meta = self.site_meta.copy()
        if self.params.site.id == "leipzig-lim":
            site_meta["truncate_columns"] = 23
        self.uuid.product = thies2nc(
            self.daily_path, self.output_path, site_meta, **self._kwargs
        )

    def process_rd_80(self) -> None:
        campina_offset = datetime.timedelta(seconds=-1)
        full_paths, self.uuid.raw = self.download_instrument(time_offset=campina_offset)
        self.uuid.product = rd802nc(full_paths, *self._args, **self._kwargs)

    def _fetch_parsivel_calibration(self) -> dict:
        output: dict = {"telegram": None, "missing_timestamps": False}
        try:
            calibration = self.processor.client.calibration(
                self.params.instrument.pid, self.params.date
            )
        except CloudnetAPIError:
            return output
        return calibration["data"]


class ProcessRainGauge(ProcessInstrument):
    def process_pluvio(self) -> None:
        if self.params.site.id == "kappelrodeck":
            raw_path, self.uuid.raw = self.download_instrument(
                time_offset=datetime.timedelta(hours=6)
            )
            pluvio2nc(raw_path, self.daily_path, self.params.date)
            full_path = [self.daily_path]
        else:
            full_path, self.uuid.raw = self.download_instrument(largest_only=True)
        data = self._get_payload_for_nc_file_augmenter(full_path)
        self.uuid.product = harmonizer.harmonize_pluvio_nc(data)

    def process_thies_precipitation_transmitter(self) -> None:
        full_path, self.uuid.raw = self.download_instrument(largest_only=True)
        data = self._get_payload_for_nc_file_augmenter(full_path)
        self.uuid.product = harmonizer.harmonize_thies_pt_nc(data)

    def process_rain_e_h3(self) -> None:
        full_path, self.uuid.raw = self.download_instrument(largest_only=True)
        self.uuid.product = rain_e_h32nc(full_path[0], *self._args, **self._kwargs)


class ProcessWeatherStation(ProcessInstrument):
    def process_weather_station(self) -> None:
        supported_sites = (
            "palaiseau",
            "lindenberg",
            "granada",
            "kenttarova",
            "hyytiala",
            "bucharest",
            "galati",
            "munich",
            "juelich",
            "lampedusa",
            "limassol",
            "laquila",
            "maido",
            "cluj",
            "falkenberg",
            "potenza",
        )
        if self.params.site.id not in supported_sites:
            raise NotImplementedError("Weather station not implemented for this site")
        time_offset = self._get_time_offset()
        if time_offset is not None:
            full_paths, self.uuid.raw = self.download_instrument(
                time_offset=time_offset
            )
            full_paths.sort()
            self.uuid.product = ws2nc(full_paths, *self._args, **self._kwargs)
        else:
            full_paths, self.uuid.raw = self.download_instrument()
            full_paths.sort()
            if self.params.site.id in ("lindenberg", "munich"):
                data = self._get_payload_for_nc_file_augmenter(full_paths[0])
                self.uuid.product = harmonizer.harmonize_ws_file(data)
            else:
                self.uuid.product = ws2nc(full_paths, *self._args, **self._kwargs)

    def process_fd12(self) -> None:
        full_path, self.uuid.raw = self.download_instrument(largest_only=True)
        self.uuid.product = fd12p2nc(full_path[0], *self._args, **self._kwargs)


class ProcessRainRadar(ProcessInstrument):
    def process_mrr_pro(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        full_paths = _unzip_gz_files(full_paths)
        self.uuid.product = mrr2nc(full_paths, *self._args, **self._kwargs)


class ProcessWeatherRadar(ProcessInstrument):
    def process_wrm200(self) -> None:
        full_paths, self.uuid.raw = self.download_instrument()
        self.uuid.product = wr2nc(full_paths, *self._args, **self._kwargs)


def _get_valid_uuids(
    uuids: list[UUID], full_paths: list[Path], valid_full_paths: list[str] | list[Path]
) -> list[UUID]:
    valid_paths = [Path(path) for path in valid_full_paths]
    return [
        uuid for uuid, full_path in zip(uuids, full_paths) if full_path in valid_paths
    ]


def _unzip_gz_files(full_paths: list[Path]) -> list[Path]:
    paths_out: list[Path] = []
    for path_in in full_paths:
        try:
            paths_out.extend(unzip_gz_file(path_in))
        except (EOFError, gzip.BadGzipFile, tarfile.TarError) as err:
            logging.warning("Cannot unzip gz file %s: %s", path_in, err)
    return paths_out


def _fix_cl51_timestamps(filename: Path, offset: datetime.timedelta) -> None:
    with open(filename, "r") as file:
        lines = file.readlines()
    for ind, line in enumerate(lines):
        if is_timestamp(line):
            date_time = line.strip("-").strip("\n")
            date_time_utc = _shift_datetime(date_time, offset)
            lines[ind] = f"-{date_time_utc}\n"
    with open(filename, "w") as file:
        file.writelines(lines)


def _apply_cl61d_time_offset(
    paths: list[Path], time_offset: datetime.timedelta | None
) -> None:
    if not paths or time_offset is None:
        return
    logging.info(
        "Shifting timestamps to UTC by %d minutes",
        time_offset / datetime.timedelta(minutes=1),
    )
    for path in paths:
        _fix_cl61d_timestamps(path, time_offset)


def _fix_cl61d_timestamps(filename: Path, offset: datetime.timedelta) -> None:
    offset_seconds = offset / datetime.timedelta(seconds=1)
    with netCDF4.Dataset(filename, "a") as nc:
        nc.variables["time"][:] -= offset_seconds


def _cl61d_boundary_hours(
    current_offset: datetime.timedelta | None,
    adjacent_offset: datetime.timedelta | None,
    direction: Literal["previous", "next"],
) -> int:
    """Calculate how many boundary hours to fetch from an adjacent day.

    Always returns at least 2 to handle cross-midnight data.
    Scales up when time offsets shift more data across the day boundary.
    """
    zero = datetime.timedelta(0)
    hours = 2
    if direction == "previous":
        if adjacent_offset is not None and adjacent_offset < zero:
            hours = max(
                hours, math.ceil(abs(adjacent_offset / datetime.timedelta(hours=1)))
            )
        if current_offset is not None and current_offset > zero:
            hours = max(hours, math.ceil(current_offset / datetime.timedelta(hours=1)))
    else:
        if adjacent_offset is not None and adjacent_offset > zero:
            hours = max(hours, math.ceil(adjacent_offset / datetime.timedelta(hours=1)))
        if current_offset is not None and current_offset < zero:
            hours = max(
                hours, math.ceil(abs(current_offset / datetime.timedelta(hours=1)))
            )
    return hours


def _doppy_stare_to_nc(
    stare: doppy.product.Stare | doppy.product.StareDepol,
    filename: Path,
    date: datetime.date,
    time_offset: datetime.timedelta | None = None,
) -> None:
    n_time = len(stare.time)
    if time_offset is not None:
        stare.time -= np.timedelta64(time_offset)
    is_valid = stare.time.astype("datetime64[D]") == np.datetime64(date)
    if not np.any(is_valid):
        raise RawDataMissingError("No valid timestamps found")
    for key, value in dataclasses.asdict(stare).items():
        if isinstance(value, np.ndarray) and value.shape[:1] == (n_time,):
            setattr(stare, key, value[is_valid])
    with doppy.netcdf.Dataset(filename, format="NETCDF4_CLASSIC") as nc:
        nc.add_dimension("time")
        nc.add_dimension("range", size=len(stare.radial_distance))
        nc.add_time(
            name="time",
            dimensions=("time",),
            standard_name="time",
            long_name="Time UTC",
            data=stare.time,
            dtype="f8",
        )
        nc.add_variable(
            name="range",
            dimensions=("range",),
            units="m",
            data=stare.radial_distance,
            dtype="f4",
        )
        nc.add_variable(
            name="elevation",
            dimensions=("time",),
            units="degrees",
            data=stare.elevation,
            dtype="f4",
            long_name="Elevation from horizontal",
        )
        nc.add_variable(
            name="beta_raw",
            dimensions=("time", "range"),
            units="sr-1 m-1",
            data=stare.beta,
            dtype="f4",
        )
        nc.add_variable(
            name="beta",
            dimensions=("time", "range"),
            units="sr-1 m-1",
            data=stare.beta,
            dtype="f4",
            mask=stare.mask_beta,
        )
        nc.add_variable(
            name="v",
            dimensions=("time", "range"),
            units="m s-1",
            long_name="Doppler velocity",
            data=stare.radial_velocity,
            dtype="f4",
            mask=stare.mask_radial_velocity,
        )
        nc.add_scalar_variable(
            name="wavelength",
            units="m",
            standard_name="radiation_wavelength",
            data=stare.wavelength,
            dtype="f4",
        )
        if isinstance(stare, doppy.product.StareDepol):
            nc.add_variable(
                name="depolarisation_raw",
                dimensions=("time", "range"),
                units="1",
                data=stare.depolarisation,
                dtype="f4",
                mask=stare.mask_depolarisation,
            )
            nc.add_variable(
                name="depolarisation",
                dimensions=("time", "range"),
                units="1",
                data=stare.depolarisation,
                dtype="f4",
                mask=stare.mask_beta | stare.mask_depolarisation,
            )
            nc.add_variable(
                name="beta_cross_raw",
                dimensions=("time", "range"),
                units="sr-1 m-1",
                data=stare.beta_cross,
                mask=stare.mask_beta_cross,
                dtype="f4",
            )
            nc.add_variable(
                name="beta_cross",
                dimensions=("time", "range"),
                units="sr-1 m-1",
                data=stare.beta_cross,
                mask=stare.mask_beta | stare.mask_beta_cross,
                dtype="f4",
            )
            nc.add_scalar_variable(
                name="polariser_bleed_through",
                units="1",
                long_name="Polariser bleed-through",
                data=stare.polariser_bleed_through,
                dtype="f4",
            )
        nc.add_attribute("serial_number", stare.system_id)
        nc.add_attribute("doppy_version", doppy.__version__)
        match stare.ray_info:
            case doppy.product.stare.RayAccumulationTime(value):
                nc.add_scalar_variable(
                    name="ray_accumulation_time",
                    units="s",
                    long_name="Ray accumulation time",
                    data=value,
                    dtype="f4",
                )
            case doppy.product.stare.PulsesPerRay(value):
                nc.add_scalar_variable(
                    name="pulses_per_ray",
                    units="1",
                    long_name="Pulses per ray",
                    data=value,
                    dtype="i4",
                )


def _doppy_wind_to_nc(
    wind: doppy.product.Wind,
    filename: Path,
    date: datetime.date,
    options: doppy.product.WindOptions | None,
    time_offset: datetime.timedelta | None = None,
) -> None:
    n_time = len(wind.time)
    if time_offset is not None:
        wind.time -= np.timedelta64(time_offset)
    is_valid = wind.time.astype("datetime64[D]") == np.datetime64(date)
    if not np.any(is_valid):
        raise RawDataMissingError("No valid timestamps found")
    for key, value in dataclasses.asdict(wind).items():
        if isinstance(value, np.ndarray) and value.shape[:1] == (n_time,):
            setattr(wind, key, value[is_valid])
    with doppy.netcdf.Dataset(filename, format="NETCDF4_CLASSIC") as nc:
        nc.add_dimension("time")
        nc.add_dimension("height", size=len(wind.height))
        nc.add_time(
            name="time",
            dimensions=("time",),
            standard_name="time",
            long_name="Time UTC",
            data=wind.time,
            dtype="f8",
        )
        nc.add_variable(
            name="height",
            dimensions=("height",),
            units="m",
            data=wind.height,
            dtype="f4",
        )
        nc.add_variable(
            name="uwind_raw",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.zonal_wind,
            mask=wind.mask_zonal_wind,
            dtype="f4",
            long_name="Non-screened zonal wind",
        )
        nc.add_variable(
            name="uwind",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.zonal_wind,
            mask=wind.mask | wind.mask_zonal_wind,
            dtype="f4",
            long_name="Zonal wind",
        )
        nc.add_variable(
            name="vwind_raw",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.meridional_wind,
            mask=wind.mask_meridional_wind,
            dtype="f4",
            long_name="Non-screened meridional wind",
        )
        nc.add_variable(
            name="vwind",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.meridional_wind,
            mask=wind.mask | wind.mask_meridional_wind,
            dtype="f4",
            long_name="Meridional wind",
        )
        nc.add_attribute("serial_number", wind.system_id)
        nc.add_attribute("doppy_version", doppy.__version__)
        if options is not None and options.azimuth_offset_deg is not None:
            nc.add_scalar_variable(
                name="azimuth_offset",
                units="degrees",
                data=options.azimuth_offset_deg,
                dtype="f4",
                long_name="Azimuth offset of the instrument (positive clockwise from north)",
            )


def _doppy_wls70_wind_to_nc(
    wind: doppy.product.Wind, filename: Path, options: doppy.product.WindOptions | None
) -> None:
    with doppy.netcdf.Dataset(filename, format="NETCDF4_CLASSIC") as nc:
        nc.add_dimension("time")
        nc.add_dimension("height", size=len(wind.height))
        nc.add_time(
            name="time",
            dimensions=("time",),
            standard_name="time",
            long_name="Time UTC",
            data=wind.time,
            dtype="f8",
        )
        nc.add_variable(
            name="height",
            dimensions=("height",),
            units="m",
            data=wind.height,
            dtype="f4",
        )
        nc.add_variable(
            name="uwind",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.zonal_wind,
            mask=wind.mask,
            dtype="f4",
            long_name="Zonal wind",
        )
        nc.add_variable(
            name="vwind",
            dimensions=("time", "height"),
            units="m s-1",
            data=wind.meridional_wind,
            mask=wind.mask,
            dtype="f4",
            long_name="Meridional wind",
        )
        nc.add_attribute("serial_number", wind.system_id)
        nc.add_attribute("doppy_version", doppy.__version__)
        if options is not None and options.azimuth_offset_deg is not None:
            nc.add_scalar_variable(
                name="azimuth_offset",
                units="degrees",
                data=options.azimuth_offset_deg,
                dtype="f4",
                long_name="Azimuth offset of the instrument (positive clockwise from north)",
            )


def _shift_datetime(date_time: str, offset: datetime.timedelta) -> str:
    """Shifts datetime N hours."""
    dt = datetime.datetime.strptime(date_time, "%Y-%m-%d %H:%M:%S")
    dt = dt - offset
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _concatenate_text_files(filenames: list, output_filename: Path) -> None:
    """Concatenates text files."""
    with open(output_filename, "wb") as target:
        for filename in filenames:
            with open(filename, "rb") as source:
                shutil.copyfileobj(source, target)


def _check_chm_version(filename: Path, identifier: str) -> None:
    def print_warning(expected: str) -> None:
        logging.warning(
            f"{expected} data submitted with incorrect identifier {identifier}"
        )

    with netCDF4.Dataset(filename) as nc:
        source = getattr(nc, "source", "")[:3].lower()
    match source, identifier:
        case "chx", "chm15x" | "chm15k":
            print_warning("chm15kx")
        case "chm", "chm15x" | "chm15kx":
            print_warning("chm15k")
