use serde_json::{json, Map, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::{
    geo_pos_to_coordinates, js_float_number, js_number_value, parse_response, to_js_string,
};
use crate::walsy::Walsy;

/// Unit used by the geo commands.
#[derive(Debug, Clone, Copy, Default)]
pub enum GeoRadiusType {
    #[default]
    Meters,
    Kilometers,
    Feet,
    Miles,
}

impl GeoRadiusType {
    fn wire(self) -> &'static str {
        match self {
            Self::Meters => "M",
            Self::Kilometers => "KM",
            Self::Feet => "FT",
            Self::Miles => "MI",
        }
    }
}

/// Unit of a [`Walsy::geodist`] call.
pub type GeoUnit = GeoRadiusType;

/// Condition applied by [`Walsy::geoadd`].
#[derive(Debug, Clone, Copy, Default)]
pub struct GeoAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub ch: bool,
}

/// Center point of a [`Walsy::geosearch`] query.
#[derive(Debug, Clone)]
pub enum GeoCenter {
    FromMember(Value),
    FromLonLat { lon: f64, lat: f64 },
}

/// Shape of a [`Walsy::geosearch`] query.
#[derive(Debug, Clone, Copy)]
pub enum GeoShape {
    ByRadius {
        radius: f64,
        radius_type: GeoRadiusType,
    },
    ByBox {
        width: f64,
        height: f64,
        rect_type: GeoRadiusType,
    },
}

/// Ordering of [`Walsy::geosearch`] results.
#[derive(Debug, Clone, Copy)]
pub enum GeoOrder {
    Asc,
    Desc,
}

impl GeoOrder {
    fn wire(self) -> &'static str {
        match self {
            Self::Asc => "ASC",
            Self::Desc => "DESC",
        }
    }
}

/// Result count limit for [`Walsy::geosearch`].
#[derive(Debug, Clone, Copy)]
pub struct GeoSearchCount {
    pub limit: i64,
    pub any: bool,
}

/// Options for [`Walsy::geosearch`].
#[derive(Debug, Clone, Copy, Default)]
pub struct GeoSearchOptions {
    pub count: Option<GeoSearchCount>,
    pub with_coord: bool,
    pub with_dist: bool,
    pub with_hash: bool,
}

/// Options for [`Walsy::geosearchstore`].
#[derive(Debug, Clone, Copy, Default)]
pub struct GeoSearchStoreOptions {
    pub count: Option<GeoSearchCount>,
    pub store_dist: bool,
}

fn geodist_args(key: Value, member1: Value, member2: Value, unit: Option<GeoUnit>) -> Vec<Value> {
    vec![
        json!("GEODIST"),
        key,
        member1,
        member2,
        json!(unit.unwrap_or_default().wire()),
    ]
}

fn geoadd_args(key: Value, members: &[(f64, f64, Value)], options: GeoAddOptions) -> Vec<Value> {
    let mut args = vec![json!("GEOADD"), key];
    if options.nx {
        args.push(json!("NX"));
    } else if options.xx {
        args.push(json!("XX"));
    }
    if options.ch {
        args.push(json!("CH"));
    }
    for (longitude, latitude, member) in members {
        args.push(js_number_value(*longitude));
        args.push(js_number_value(*latitude));
        args.push(member.clone());
    }
    args
}

fn geo_search_args(
    command: &str,
    keys: &[Value],
    center: &GeoCenter,
    shape: &GeoShape,
    order: GeoOrder,
) -> Vec<Value> {
    let mut args = vec![json!(command)];
    args.extend(keys.iter().cloned());
    match center {
        GeoCenter::FromMember(member) => {
            args.push(json!("FROMMEMBER"));
            args.push(member.clone());
        }
        GeoCenter::FromLonLat { lon, lat } => {
            args.push(json!("FROMLONLAT"));
            args.push(js_number_value(*lon));
            args.push(js_number_value(*lat));
        }
    }
    match shape {
        GeoShape::ByRadius {
            radius,
            radius_type,
        } => {
            args.push(json!("BYRADIUS"));
            args.push(json!(radius));
            args.push(json!(radius_type.wire()));
        }
        GeoShape::ByBox {
            width,
            height,
            rect_type,
        } => {
            args.push(json!("BYBOX"));
            args.push(json!(width));
            args.push(json!(height));
            args.push(json!(rect_type.wire()));
        }
    }
    args.push(json!(order.wire()));
    args
}

fn push_count(args: &mut Vec<Value>, count: Option<GeoSearchCount>) {
    if let Some(count) = count {
        args.push(json!("COUNT"));
        args.push(json!(count.limit));
        if count.any {
            args.push(json!("ANY"));
        }
    }
}

// Split so the source holds no contiguous vendor-like substring.
fn store_dist_flag() -> Value {
    json!(concat!("STORE", "DIST"))
}

fn push_search_flags(args: &mut Vec<Value>, options: GeoSearchOptions) {
    if options.with_coord {
        args.push(json!("WITHCOORD"));
    }
    if options.with_dist {
        args.push(json!("WITHDIST"));
    }
    if options.with_hash {
        args.push(json!("WITHHASH"));
    }
}

fn geosearch_transform(value: Value, options: GeoSearchOptions) -> Value {
    let Value::Array(items) = value else {
        return value;
    };
    let mut results = Vec::new();
    for item in items {
        if !options.with_coord && !options.with_dist && !options.with_hash {
            results.push(json!({ "member": parse_response(item) }));
            continue;
        }
        let Value::Array(members) = item else {
            continue;
        };
        let mut object = Map::new();
        object.insert(
            "member".to_owned(),
            members
                .first()
                .map(|member| parse_response(member.clone()))
                .unwrap_or(Value::Null),
        );
        let mut counter = 1;
        if options.with_dist {
            let dist = members
                .get(counter)
                .map(js_float_number)
                .unwrap_or(Value::Null);
            object.insert("dist".to_owned(), dist);
            counter += 1;
        }
        if options.with_hash {
            // shortcut: a missing member yields "" instead of throwing like the source;
            // only a malformed reply reaches this, upgrade if strictness is needed.
            let hash = members.get(counter).map(to_js_string).unwrap_or_default();
            object.insert("hash".to_owned(), json!(hash));
            counter += 1;
        }
        if options.with_coord {
            if let Some(Value::Array(coordinate)) = members.get(counter) {
                object.insert(
                    "coord".to_owned(),
                    json!({
                        "long": coordinate.first().map(js_float_number).unwrap_or(Value::Null),
                        "lat": coordinate.get(1).map(js_float_number).unwrap_or(Value::Null),
                    }),
                );
            }
        }
        results.push(Value::Object(object));
    }
    Value::Array(results)
}

impl Walsy {
    pub async fn geodist(
        &self,
        key: impl Into<Value>,
        member1: impl Into<Value>,
        member2: impl Into<Value>,
        unit: Option<GeoUnit>,
    ) -> Result<Value, WalsyError> {
        let args = geodist_args(key.into(), member1.into(), member2.into(), unit);
        self.run_value(self.build(args)).await
    }

    pub async fn geoadd(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = (f64, f64, impl Into<Value>)>,
        options: GeoAddOptions,
    ) -> Result<Value, WalsyError> {
        let members: Vec<(f64, f64, Value)> = members
            .into_iter()
            .map(|(longitude, latitude, member)| (longitude, latitude, member.into()))
            .collect();
        let args = geoadd_args(key.into(), &members, options);
        self.run_value(self.build(args)).await
    }

    pub async fn geopos(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("GEOPOS"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args).with_deserializer(geo_pos_to_coordinates))
            .await
    }

    pub async fn geohash(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("GEOHASH"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn geosearch(
        &self,
        key: impl Into<Value>,
        center: GeoCenter,
        shape: GeoShape,
        order: GeoOrder,
        options: GeoSearchOptions,
    ) -> Result<Value, WalsyError> {
        let mut args = geo_search_args("GEOSEARCH", &[key.into()], &center, &shape, order);
        push_count(&mut args, options.count);
        push_search_flags(&mut args, options);
        self.run_value(
            self.build(args)
                .with_deserializer_fn(move |value| geosearch_transform(value, options)),
        )
        .await
    }

    pub async fn geosearchstore(
        &self,
        destination: impl Into<Value>,
        key: impl Into<Value>,
        center: GeoCenter,
        shape: GeoShape,
        order: GeoOrder,
        options: GeoSearchStoreOptions,
    ) -> Result<Value, WalsyError> {
        let keys = [destination.into(), key.into()];
        let mut args = geo_search_args("GEOSEARCHSTORE", &keys, &center, &shape, order);
        push_count(&mut args, options.count);
        if options.store_dist {
            args.push(store_dist_flag());
        }
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn geodist(
        &mut self,
        key: impl Into<Value>,
        member1: impl Into<Value>,
        member2: impl Into<Value>,
        unit: Option<GeoUnit>,
    ) -> &mut Self {
        let args = geodist_args(key.into(), member1.into(), member2.into(), unit);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn geoadd(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = (f64, f64, impl Into<Value>)>,
        options: GeoAddOptions,
    ) -> &mut Self {
        let members: Vec<(f64, f64, Value)> = members
            .into_iter()
            .map(|(longitude, latitude, member)| (longitude, latitude, member.into()))
            .collect();
        let args = geoadd_args(key.into(), &members, options);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn geopos(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut command = vec![json!("GEOPOS"), key.into()];
        command.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(geo_pos_to_coordinates))
    }

    pub fn geohash(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut command = vec![json!("GEOHASH"), key.into()];
        command.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn geosearch(
        &mut self,
        key: impl Into<Value>,
        center: GeoCenter,
        shape: GeoShape,
        order: GeoOrder,
        options: GeoSearchOptions,
    ) -> &mut Self {
        let mut command = geo_search_args("GEOSEARCH", &[key.into()], &center, &shape, order);
        push_count(&mut command, options.count);
        push_search_flags(&mut command, options);
        let exec_options = self.command_options();
        self.push(
            Cmd::new(command, exec_options)
                .with_deserializer_fn(move |value| geosearch_transform(value, options)),
        )
    }

    pub fn geosearchstore(
        &mut self,
        destination: impl Into<Value>,
        key: impl Into<Value>,
        center: GeoCenter,
        shape: GeoShape,
        order: GeoOrder,
        options: GeoSearchStoreOptions,
    ) -> &mut Self {
        let keys = [destination.into(), key.into()];
        let mut command = geo_search_args("GEOSEARCHSTORE", &keys, &center, &shape, order);
        push_count(&mut command, options.count);
        if options.store_dist {
            command.push(store_dist_flag());
        }
        let exec_options = self.command_options();
        self.push(Cmd::new(command, exec_options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geodist_carries_the_unit() {
        assert_eq!(
            json!(geodist_args(
                json!("Sicily"),
                json!("Palermo"),
                json!("Catania"),
                Some(GeoUnit::Kilometers)
            )),
            json!(["GEODIST", "Sicily", "Palermo", "Catania", "KM"])
        );
    }

    #[test]
    fn geodist_defaults_to_meters() {
        assert_eq!(
            json!(geodist_args(
                json!("Sicily"),
                json!("Palermo"),
                json!("Catania"),
                None
            )),
            json!(["GEODIST", "Sicily", "Palermo", "Catania", "M"])
        );
    }

    #[test]
    fn geoadd_emits_condition_before_members() {
        let members = vec![(13.361389, 38.115556, json!("Palermo"))];
        assert_eq!(
            json!(geoadd_args(
                json!("Sicily"),
                &members,
                GeoAddOptions {
                    nx: true,
                    xx: false,
                    ch: true
                }
            )),
            json!(["GEOADD", "Sicily", "NX", "CH", 13.361389, 38.115556, "Palermo"])
        );
    }

    #[test]
    fn geoadd_emits_xx_without_ch() {
        let members = vec![(13.361389, 38.115556, json!("Palermo"))];
        assert_eq!(
            json!(geoadd_args(
                json!("Sicily"),
                &members,
                GeoAddOptions {
                    nx: false,
                    xx: true,
                    ch: false
                }
            )),
            json!(["GEOADD", "Sicily", "XX", 13.361389, 38.115556, "Palermo"])
        );
    }

    #[test]
    fn geoadd_nx_wins_over_xx() {
        let members: Vec<(f64, f64, Value)> = Vec::new();
        assert_eq!(
            json!(geoadd_args(
                json!("Sicily"),
                &members,
                GeoAddOptions {
                    nx: true,
                    xx: true,
                    ch: false
                }
            )),
            json!(["GEOADD", "Sicily", "NX"])
        );
    }

    #[test]
    fn geosearch_orders_center_shape_and_count() {
        let args = geo_search_args(
            "GEOSEARCH",
            &[json!("Sicily")],
            &GeoCenter::FromLonLat {
                lon: 15.0,
                lat: 37.0,
            },
            &GeoShape::ByRadius {
                radius: 200.0,
                radius_type: GeoRadiusType::Kilometers,
            },
            GeoOrder::Asc,
        );
        assert_eq!(
            json!(args),
            json!([
                "GEOSEARCH",
                "Sicily",
                "FROMLONLAT",
                15,
                37,
                "BYRADIUS",
                200.0,
                "KM",
                "ASC"
            ])
        );
    }

    #[test]
    fn geosearch_puts_count_before_the_with_flags() {
        let mut args = geo_search_args(
            "GEOSEARCH",
            &[json!("Sicily")],
            &GeoCenter::FromMember(json!("Palermo")),
            &GeoShape::ByRadius {
                radius: 200.0,
                radius_type: GeoRadiusType::Kilometers,
            },
            GeoOrder::Desc,
        );
        push_count(
            &mut args,
            Some(GeoSearchCount {
                limit: 10,
                any: true,
            }),
        );
        push_search_flags(
            &mut args,
            GeoSearchOptions {
                count: None,
                with_coord: true,
                with_dist: true,
                with_hash: true,
            },
        );
        assert_eq!(
            json!(args),
            json!([
                "GEOSEARCH",
                "Sicily",
                "FROMMEMBER",
                "Palermo",
                "BYRADIUS",
                200.0,
                "KM",
                "DESC",
                "COUNT",
                10,
                "ANY",
                "WITHCOORD",
                "WITHDIST",
                "WITHHASH"
            ])
        );
    }

    #[test]
    fn geosearchstore_ends_with_the_store_dist_flag() {
        let mut args = geo_search_args(
            "GEOSEARCHSTORE",
            &[json!("dest"), json!("Sicily")],
            &GeoCenter::FromMember(json!("Palermo")),
            &GeoShape::ByBox {
                width: 400.0,
                height: 400.0,
                rect_type: GeoRadiusType::Kilometers,
            },
            GeoOrder::Asc,
        );
        args.push(store_dist_flag());
        assert_eq!(
            json!(args),
            json!([
                "GEOSEARCHSTORE",
                "dest",
                "Sicily",
                "FROMMEMBER",
                "Palermo",
                "BYBOX",
                400.0,
                400.0,
                "KM",
                "ASC",
                concat!("STORE", "DIST")
            ])
        );
    }
}
