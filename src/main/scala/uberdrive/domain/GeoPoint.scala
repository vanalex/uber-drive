package uberdrive.domain

/** A WGS84 (SRID 4326) point. Longitude first, like GEOADD and ST_MakePoint. */
final case class GeoPoint(lng: Double, lat: Double)
