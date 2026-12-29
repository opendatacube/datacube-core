# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import rasterio
from odc.geo import wh_
from odc.geo.geobox import GeoBox

from datacube import Datacube
from datacube.testutils import gen_tiff_dataset, mk_sample_dataset, mk_test_image


def test_with_driver(tmpdir) -> None:
    tmpdir = Path(str(tmpdir))

    spatial = {
        "resolution": (15, -15),
        "offset": (11230, 1381110),
    }

    nodata = -999
    aa = mk_test_image(96, 64, "int16", nodata=nodata)

    ds, geobox = gen_tiff_dataset(
        [SimpleNamespace(name="aa", values=aa, nodata=nodata)],
        tmpdir,
        prefix="ds1-",
        timestamp="2018-07-19",
        eo3=True,
        **spatial,
    )
    assert ds.time is not None
    mm = ["aa"]
    mm = [ds.product.measurements[k] for k in mm]
    sources = Datacube.group_datasets([ds], "time")

    ds_data = Datacube.load_data(sources, geobox, mm, driver="rio", dask_chunks={})
    assert ds_data is not None


@pytest.mark.parametrize("dask_chunks", [None, {}])
def test_with_driver_multiband(tmp_path: Path, dask_chunks) -> None:
    nodata = -999
    b1 = mk_test_image(32, 24, "int16", nodata=nodata)
    b2 = np.where(b1 == nodata, nodata, b1 + 100).astype("int16")
    b3 = np.where(b1 == nodata, nodata, b1 + 200).astype("int16")

    geobox = GeoBox.from_bbox(
        (11230, 1381110 - 24 * 15, 11230 + 32 * 15, 1381110),
        crs="EPSG:3577",
        shape=wh_(32, 24),
    )
    tif_path = tmp_path / "multiband.tif"
    with rasterio.open(
        tif_path,
        "w",
        driver="GTiff",
        height=geobox.height,
        width=geobox.width,
        count=3,
        dtype="int16",
        crs=str(geobox.crs),
        transform=geobox.transform,
        nodata=nodata,
    ) as dst:
        dst.write(b1, 1)
        dst.write(b2, 2)
        dst.write(b3, 3)

    bands = [
        {
            "name": "red",
            "path": tif_path.name,
            "band": 1,
            "dtype": "int16",
            "nodata": nodata,
        },
        {
            "name": "green",
            "path": tif_path.name,
            "band": 2,
            "dtype": "int16",
            "nodata": nodata,
        },
        {
            "name": "blue",
            "path": tif_path.name,
            "band": 3,
            "dtype": "int16",
            "nodata": nodata,
        },
    ]
    ds = mk_sample_dataset(
        bands,
        uri=(tmp_path / "metadata.yaml").as_uri(),
        timestamp="2018-07-19",
        geobox=geobox,
        eo3=True,
    )
    mm = [ds.product.measurements[k] for k in ("red", "green", "blue")]
    sources = Datacube.group_datasets([ds], "time")

    ds_data = Datacube.load_data(
        sources, geobox, mm, driver="rio", dask_chunks=dask_chunks
    )
    ds_data = ds_data.compute()
    np.testing.assert_array_equal(ds_data["red"].isel(time=0).values, b1)
    np.testing.assert_array_equal(ds_data["green"].isel(time=0).values, b2)
    np.testing.assert_array_equal(ds_data["blue"].isel(time=0).values, b3)
