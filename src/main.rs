use axum::{
    extract::{DefaultBodyLimit, Multipart, Path as AxumPath, State},
    http::{header, StatusCode},
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use geo::{
    BooleanOps, BoundingRect, Coord, GeodesicArea, Geometry, Intersects, LineString, MultiPolygon,
    Point, Polygon, Rect,
};
use geojson::{Feature, FeatureCollection};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use shapefile::dbase::FieldValue;
use std::{
    path::Path as FsPath,
    sync::{Arc, RwLock},
};

const EARTH_RADIUS_M: f64 = 6_371_008.8;

struct AdminArea {
    attrs: Vec<String>,
    area_km2: f64,
    geometry: Geometry<f64>,
    bbox: Rect<f64>,
}

struct VillagePoint {
    attrs: Vec<String>,
    lat: f64,
    lon: f64,
}

struct ProvinceArea {
    attrs: Vec<String>,
    geometry: Geometry<f64>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct SubdistrictMapping {
    tambon_col: Option<String>,
    amphoe_col: Option<String>,
    province_col: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct VillageMapping {
    name_col: Option<String>,
    moo_col: Option<String>,
    tambon_col: Option<String>,
    amphoe_col: Option<String>,
    province_col: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct ProvinceMapping {
    name_col: Option<String>,
}

#[derive(Default)]
struct LayerStore {
    areas: Vec<AdminArea>,
    areas_file: Option<String>,
    areas_columns: Vec<String>,
    areas_encoding: String,
    areas_mapping: SubdistrictMapping,

    villages: Vec<VillagePoint>,
    villages_file: Option<String>,
    villages_columns: Vec<String>,
    villages_encoding: String,
    villages_mapping: VillageMapping,

    provinces: Vec<ProvinceArea>,
    provinces_file: Option<String>,
    provinces_columns: Vec<String>,
    provinces_encoding: String,
    provinces_mapping: ProvinceMapping,
}

struct AppState {
    store: RwLock<LayerStore>,
}

#[derive(Serialize)]
struct LayerStatus {
    subdistrict_count: usize,
    subdistrict_file: Option<String>,
    subdistrict_columns: Vec<String>,
    subdistrict_encoding: String,
    subdistrict_mapping: SubdistrictMapping,

    village_count: usize,
    village_file: Option<String>,
    village_columns: Vec<String>,
    village_encoding: String,
    village_mapping: VillageMapping,

    province_count: usize,
    province_file: Option<String>,
    province_columns: Vec<String>,
    province_encoding: String,
    province_mapping: ProvinceMapping,
}

#[derive(Serialize)]
struct UploadResponse {
    layer_type: String,
    filename: String,
    count: usize,
    columns: Vec<String>,
    encoding: String,
    mapping: Value,
    sample: String,
    warning: Option<String>,
}

#[derive(Deserialize)]
struct UpdateMappingRequest {
    #[serde(default)]
    tambon_col: Option<String>,
    #[serde(default)]
    amphoe_col: Option<String>,
    #[serde(default)]
    province_col: Option<String>,
    #[serde(default)]
    name_col: Option<String>,
    #[serde(default)]
    moo_col: Option<String>,
}

#[derive(Serialize)]
struct UpdateMappingResponse {
    sample: String,
}

struct CaseRecord {
    id: String,
    name: String,
    lat: f64,
    lon: f64,
    date: String,
    extra: Vec<(String, String)>,
}

struct ParsedCsv {
    records: Vec<CaseRecord>,
    skipped_rows: usize,
    lat_col: String,
    lon_col: String,
    extra_headers: Vec<String>,
}

#[derive(Deserialize)]
struct AnalyzeRequest {
    csv_text: String,
    inner_km: f64,
    outer_km: f64,
    #[serde(default)]
    lat_col: Option<String>,
    #[serde(default)]
    lon_col: Option<String>,
    #[serde(default)]
    farms_csv_text: Option<String>,
    #[serde(default)]
    farms_lat_col: Option<String>,
    #[serde(default)]
    farms_lon_col: Option<String>,
}

#[derive(Serialize)]
struct AffectedSummary {
    level: u8,
    zone: String,
    tambon: String,
    amphoe: String,
    province: String,
    area_km2: f64,
}

#[derive(Serialize)]
struct VillageSummary {
    level: u8,
    zone: String,
    village: String,
    moo: String,
    tambon: String,
    amphoe: String,
    province: String,
    nearest_case: String,
    distance_km: f64,
    lat: f64,
    lon: f64,
}

#[derive(Serialize)]
struct FarmSummary {
    level: u8,
    zone: String,
    id: String,
    name: String,
    date: String,
    nearest_case: String,
    distance_km: f64,
    lat: f64,
    lon: f64,
    extra: Vec<(String, String)>,
}

#[derive(Serialize)]
struct AreaStats {
    inner_km: f64,
    outer_km: f64,
    inner_dissolved_km2: f64,
    outer_dissolved_km2: f64,
    outer_ring_km2: f64,
    affected_subdistricts_km2: f64,
    skipped_rows: usize,
    detected_lat_col: String,
    detected_lon_col: String,
    farms_total: usize,
    farms_in_inner: usize,
    farms_in_outer_ring: usize,
    farms_outside: usize,
    farms_skipped_rows: usize,
}

#[derive(Serialize)]
struct AnalyzeResponse {
    points: FeatureCollection,
    inner_zones: FeatureCollection,
    outer_zones: FeatureCollection,
    inner_zones_dissolved: FeatureCollection,
    outer_zones_dissolved: FeatureCollection,
    affected_areas: FeatureCollection,
    context_areas: FeatureCollection,
    affected_villages: FeatureCollection,
    farms: FeatureCollection,
    summary: Vec<AffectedSummary>,
    village_summary: Vec<VillageSummary>,
    farm_summary: Vec<FarmSummary>,
    farm_extra_headers: Vec<String>,
    stats: AreaStats,
}

#[tokio::main]
async fn main() {
    let state = Arc::new(AppState {
        store: RwLock::new(LayerStore::default()),
    });

    let app = Router::new()
        .route("/", get(index_page))
        .route("/assets/leaflet.js", get(leaflet_js))
        .route("/assets/leaflet.css", get(leaflet_css))
        .route("/api/status", get(get_status))
        .route("/api/basemap", get(get_basemap))
        .route("/api/upload/{layer_type}", post(upload_layer))
        .route("/api/mapping/{layer_type}", post(update_mapping))
        .route("/api/clear", post(clear_all_layers))
        .route("/api/analyze", post(analyze_cases))
        .layer(DefaultBodyLimit::max(250 * 1024 * 1024))
        .with_state(state);

    let addr = "127.0.0.1:3000";
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let url = format!("http://{}", addr);
    println!("เปิดใช้งานระบบสอบสวนและกำหนดเขตโรคระบาดได้ที่ {}", url);
    println!(
        "ประมวลผลแบบ Multi-core (Rayon {} เธรด) | รองรับ UTF-8 และ Windows-874 อัตโนมัติ",
        rayon::current_num_threads()
    );
    println!("(ห้ามปิดหน้าต่างนี้ระหว่างใช้งาน — ปิดหน้าต่างนี้เมื่อต้องการปิดโปรแกรม)");

    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", &url])
        .spawn();
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(&url).spawn();

    #[cfg(target_os = "linux")]
    let _ = std::process::Command::new("xdg-open").arg(&url).spawn();

    axum::serve(listener, app).await.unwrap();
}

async fn index_page() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn leaflet_js() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        include_str!("../static/leaflet.js"),
    )
}

async fn leaflet_css() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("../static/leaflet.css"),
    )
}

async fn get_status(State(state): State<Arc<AppState>>) -> Json<LayerStatus> {
    let store = state.store.read().unwrap();
    Json(LayerStatus {
        subdistrict_count: store.areas.len(),
        subdistrict_file: store.areas_file.clone(),
        subdistrict_columns: store.areas_columns.clone(),
        subdistrict_encoding: store.areas_encoding.clone(),
        subdistrict_mapping: store.areas_mapping.clone(),

        village_count: store.villages.len(),
        village_file: store.villages_file.clone(),
        village_columns: store.villages_columns.clone(),
        village_encoding: store.villages_encoding.clone(),
        village_mapping: store.villages_mapping.clone(),

        province_count: store.provinces.len(),
        province_file: store.provinces_file.clone(),
        province_columns: store.provinces_columns.clone(),
        province_encoding: store.provinces_encoding.clone(),
        province_mapping: store.provinces_mapping.clone(),
    })
}

async fn get_basemap(State(state): State<Arc<AppState>>) -> Json<FeatureCollection> {
    let store = state.store.read().unwrap();
    let name_idx = col_idx(&store.provinces_columns, &store.provinces_mapping.name_col);
    let features = store
        .provinces
        .iter()
        .map(|p| {
            let mut props = Map::new();
            props.insert("province".into(), json!(attr_at(&p.attrs, name_idx)));
            to_feature(&p.geometry, props)
        })
        .collect();
    Json(make_fc(features))
}

async fn clear_all_layers(State(state): State<Arc<AppState>>) -> StatusCode {
    {
        let mut store = state.store.write().unwrap();
        *store = LayerStore::default();
    }
    let temp_root = std::env::temp_dir().join("outbreak_map_uploads");
    let _ = std::fs::remove_dir_all(&temp_root);
    println!("[ล้างข้อมูล] ล้าง Shapefile ทั้งหมดออกจากหน่วยความจำแล้ว");
    StatusCode::OK
}

async fn update_mapping(
    State(state): State<Arc<AppState>>,
    AxumPath(layer_type): AxumPath<String>,
    Json(req): Json<UpdateMappingRequest>,
) -> Result<Json<UpdateMappingResponse>, (StatusCode, String)> {
    let mut store = state.store.write().unwrap();
    let sample = match layer_type.as_str() {
        "subdistrict" => {
            store.areas_mapping = SubdistrictMapping {
                tambon_col: clean_opt(req.tambon_col),
                amphoe_col: clean_opt(req.amphoe_col),
                province_col: clean_opt(req.province_col),
            };
            format_subdistrict_sample(&store.areas, &store.areas_columns, &store.areas_mapping)
        }
        "village" => {
            store.villages_mapping = VillageMapping {
                name_col: clean_opt(req.name_col),
                moo_col: clean_opt(req.moo_col),
                tambon_col: clean_opt(req.tambon_col),
                amphoe_col: clean_opt(req.amphoe_col),
                province_col: clean_opt(req.province_col),
            };
            format_village_sample(
                &store.villages,
                &store.villages_columns,
                &store.villages_mapping,
            )
        }
        "province" => {
            store.provinces_mapping = ProvinceMapping {
                name_col: clean_opt(req.name_col),
            };
            format_province_sample(
                &store.provinces,
                &store.provinces_columns,
                &store.provinces_mapping,
            )
        }
        _ => return Err((StatusCode::BAD_REQUEST, "ประเภทชั้นข้อมูลไม่ถูกต้อง".into())),
    };

    Ok(Json(UpdateMappingResponse { sample }))
}

async fn upload_layer(
    State(state): State<Arc<AppState>>,
    AxumPath(layer_type): AxumPath<String>,
    mut multipart: Multipart,
) -> Result<Json<UploadResponse>, (StatusCode, String)> {
    if !matches!(layer_type.as_str(), "subdistrict" | "village" | "province") {
        return Err((StatusCode::BAD_REQUEST, "ประเภทชั้นข้อมูลไม่ถูกต้อง".into()));
    }

    let temp_dir = std::env::temp_dir()
        .join("outbreak_map_uploads")
        .join(&layer_type);
    let _ = std::fs::remove_dir_all(&temp_dir);
    std::fs::create_dir_all(&temp_dir).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("สร้างโฟลเดอร์ชั่วคราวไม่สำเร็จ: {}", e),
        )
    })?;

    let mut has_shp = false;
    let mut has_dbf = false;
    let mut orig_name = String::new();

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("รับไฟล์ไม่สำเร็จ: {}", e)))?
    {
        let Some(file_name) = field.file_name().map(|s| s.to_string()) else {
            continue;
        };
        let ext = FsPath::new(&file_name)
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_lowercase();

        if !matches!(ext.as_str(), "shp" | "dbf" | "shx" | "prj" | "cpg") {
            continue;
        }

        let bytes = field
            .bytes()
            .await
            .map_err(|e| (StatusCode::BAD_REQUEST, format!("อ่านข้อมูลไฟล์ไม่สำเร็จ: {}", e)))?;

        if ext == "shp" {
            has_shp = true;
            orig_name = file_name;
        } else if ext == "dbf" {
            has_dbf = true;
        }

        let target = temp_dir.join(format!("layer.{}", ext));
        std::fs::write(&target, &bytes).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("บันทึกไฟล์ชั่วคราวไม่สำเร็จ: {}", e),
            )
        })?;
    }

    if !has_shp {
        return Err((
            StatusCode::BAD_REQUEST,
            "ไม่พบไฟล์ .shp กรุณาเลือกไฟล์ .shp และ .dbf คู่กันครับ".into(),
        ));
    }
    if !has_dbf {
        return Err((
            StatusCode::BAD_REQUEST,
            "ไม่พบไฟล์ .dbf (ชื่อพื้นที่) กรุณากด Ctrl เลือกไฟล์ .shp และ .dbf พร้อมกันครับ".into(),
        ));
    }

    let shp_path = temp_dir.join("layer.shp");
    let state_clone = Arc::clone(&state);
    let layer_type_clone = layer_type.clone();
    let orig_name_clone = orig_name.clone();

    let resp =
        tokio::task::spawn_blocking(move || -> Result<UploadResponse, (StatusCode, String)> {
            match layer_type_clone.as_str() {
                "subdistrict" => {
                    let (areas, columns, encoding, warning) = load_subdistricts(&shp_path)
                        .map_err(|e| {
                            (StatusCode::BAD_REQUEST, format!("อ่านไฟล์ตำบลไม่สำเร็จ: {}", e))
                        })?;
                    let mapping = SubdistrictMapping {
                        tambon_col: auto_pick_col(
                            &columns,
                            &[
                                "SD_NAME_T",
                                "TAM_NAM_T",
                                "TB_TN",
                                "ADM3_TH",
                                "TAM_NAME",
                                "T_NAME_T",
                                "TAMBON_T",
                                "NAME_3",
                            ],
                        ),
                        amphoe_col: auto_pick_col(
                            &columns,
                            &[
                                "D_NAME_T",
                                "AMP_NAM_T",
                                "AP_TN",
                                "ADM2_TH",
                                "AMP_NAME",
                                "A_NAME_T",
                                "AMPHOE_T",
                                "NAME_2",
                            ],
                        ),
                        province_col: auto_pick_col(
                            &columns,
                            &[
                                "P_NAME_T",
                                "PROV_NAM_T",
                                "PV_TN",
                                "ADM1_TH",
                                "PRV_NAME",
                                "P_NAME",
                                "PROV_T",
                                "NAME_1",
                            ],
                        ),
                    };
                    let sample = format_subdistrict_sample(&areas, &columns, &mapping);
                    let count = areas.len();

                    let mut store = state_clone.store.write().unwrap();
                    store.areas = areas;
                    store.areas_file = Some(orig_name_clone.clone());
                    store.areas_columns = columns.clone();
                    store.areas_encoding = encoding.clone();
                    store.areas_mapping = mapping.clone();

                    Ok(UploadResponse {
                        layer_type: layer_type_clone,
                        filename: orig_name_clone,
                        count,
                        columns,
                        encoding,
                        mapping: json!(mapping),
                        sample,
                        warning,
                    })
                }
                "village" => {
                    let (villages, columns, encoding, warning) =
                        load_villages(&shp_path).map_err(|e| {
                            (
                                StatusCode::BAD_REQUEST,
                                format!("อ่านไฟล์หมู่บ้านไม่สำเร็จ: {}", e),
                            )
                        })?;
                    let mapping = VillageMapping {
                        name_col: auto_pick_col(
                            &columns,
                            &[
                                "NAME",
                                "VILL_NAM_T",
                                "V_NAME_T",
                                "VILLAGE_T",
                                "BAN_NAM_T",
                                "NAME_T",
                                "VILL_T",
                                "VILL_NAME",
                            ],
                        ),
                        moo_col: auto_pick_col(
                            &columns,
                            &[
                                "MOO_NO", "VILL_NO", "MOO", "VILL_", "MOOBAN", "V_NO", "VILL_ID",
                            ],
                        ),
                        tambon_col: auto_pick_col(
                            &columns,
                            &[
                                "TAM_NAME",
                                "SD_NAME_T",
                                "TAM_NAM_T",
                                "TB_TN",
                                "T_NAME_T",
                                "TAMBON_T",
                            ],
                        ),
                        amphoe_col: auto_pick_col(
                            &columns,
                            &[
                                "AMP_NAME",
                                "D_NAME_T",
                                "AMP_NAM_T",
                                "AP_TN",
                                "A_NAME_T",
                                "AMPHOE_T",
                            ],
                        ),
                        province_col: auto_pick_col(
                            &columns,
                            &[
                                "PRV_NAME",
                                "P_NAME_T",
                                "PROV_NAM_T",
                                "PV_TN",
                                "P_NAME",
                                "PROV_T",
                            ],
                        ),
                    };
                    let sample = format_village_sample(&villages, &columns, &mapping);
                    let count = villages.len();

                    let mut store = state_clone.store.write().unwrap();
                    store.villages = villages;
                    store.villages_file = Some(orig_name_clone.clone());
                    store.villages_columns = columns.clone();
                    store.villages_encoding = encoding.clone();
                    store.villages_mapping = mapping.clone();

                    Ok(UploadResponse {
                        layer_type: layer_type_clone,
                        filename: orig_name_clone,
                        count,
                        columns,
                        encoding,
                        mapping: json!(mapping),
                        sample,
                        warning,
                    })
                }
                "province" => {
                    let (provinces, columns, encoding, warning) = load_provinces_basemap(&shp_path)
                        .map_err(|e| {
                            (
                                StatusCode::BAD_REQUEST,
                                format!("อ่านไฟล์จังหวัดไม่สำเร็จ: {}", e),
                            )
                        })?;
                    let mapping = ProvinceMapping {
                        name_col: auto_pick_col(
                            &columns,
                            &[
                                "P_NAME_T",
                                "PROV_NAM_T",
                                "PV_TN",
                                "ADM1_TH",
                                "PRV_NAME",
                                "P_NAME_E",
                                "NAME_1",
                            ],
                        ),
                    };
                    let sample = format_province_sample(&provinces, &columns, &mapping);
                    let count = provinces.len();

                    let mut store = state_clone.store.write().unwrap();
                    store.provinces = provinces;
                    store.provinces_file = Some(orig_name_clone.clone());
                    store.provinces_columns = columns.clone();
                    store.provinces_encoding = encoding.clone();
                    store.provinces_mapping = mapping.clone();

                    Ok(UploadResponse {
                        layer_type: layer_type_clone,
                        filename: orig_name_clone,
                        count,
                        columns,
                        encoding,
                        mapping: json!(mapping),
                        sample,
                        warning,
                    })
                }
                _ => unreachable!(),
            }
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ประมวลผลไฟล์ขัดข้อง: {}", e),
            )
        })??;

    println!(
        "[อัปโหลด {}] {} ({}) -> {} รายการ | {}",
        resp.layer_type, resp.filename, resp.encoding, resp.count, resp.sample
    );
    Ok(Json(resp))
}

async fn analyze_cases(
    State(state): State<Arc<AppState>>,
    Json(req): Json<AnalyzeRequest>,
) -> Result<Json<AnalyzeResponse>, (StatusCode, String)> {
    let state_clone = Arc::clone(&state);
    let response = tokio::task::spawn_blocking(move || run_analysis(&state_clone, req))
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ประมวลผลขัดข้อง: {}", e),
            )
        })??;

    Ok(Json(response))
}

fn run_analysis(
    state: &Arc<AppState>,
    req: AnalyzeRequest,
) -> Result<AnalyzeResponse, (StatusCode, String)> {
    let parsed_cases = parse_flexible_csv(
        &req.csv_text,
        req.lat_col.as_deref(),
        req.lon_col.as_deref(),
        "CASE",
        "จุดเกิดโรค",
    )
    .map_err(|msg| {
        (
            StatusCode::BAD_REQUEST,
            format!("CSV จุดเกิดโรค (ไฟล์ที่ 1): {}", msg),
        )
    })?;

    let cases = parsed_cases.records;
    let store = state.store.read().unwrap();
    let inner_km = req.inner_km.min(req.outer_km);
    let outer_km = req.inner_km.max(req.outer_km);

    let mut point_features = Vec::with_capacity(cases.len());
    let mut inner_features = Vec::with_capacity(cases.len());
    let mut outer_features = Vec::with_capacity(cases.len());
    let mut inner_polys = Vec::with_capacity(cases.len());
    let mut outer_polys = Vec::with_capacity(cases.len());
    let mut case_geoms: Vec<(Geometry<f64>, Rect<f64>, Geometry<f64>, Rect<f64>)> =
        Vec::with_capacity(cases.len());

    let mut global_min_x = f64::MAX;
    let mut global_max_x = f64::MIN;
    let mut global_min_y = f64::MAX;
    let mut global_max_y = f64::MIN;

    for c in &cases {
        let pt = Point::new(c.lon, c.lat);
        let mut pt_props = Map::new();
        pt_props.insert("id".into(), json!(c.id));
        pt_props.insert("name".into(), json!(c.name));
        pt_props.insert("date".into(), json!(c.date));
        pt_props.insert("lat".into(), json!(c.lat));
        pt_props.insert("lon".into(), json!(c.lon));
        pt_props.insert("extra".into(), json!(c.extra));
        point_features.push(to_feature(&Geometry::Point(pt), pt_props));

        let inner_poly = create_geodesic_circle(c.lat, c.lon, inner_km * 1000.0, 72);
        let outer_poly = create_geodesic_circle(c.lat, c.lon, outer_km * 1000.0, 72);
        let inner_area = round2(polygon_area_km2(&inner_poly));
        let outer_area = round2(polygon_area_km2(&outer_poly));

        inner_polys.push(inner_poly.clone());
        outer_polys.push(outer_poly.clone());

        let inner_geom = Geometry::Polygon(inner_poly.clone());
        let outer_geom = Geometry::Polygon(outer_poly.clone());

        let mut inner_props = Map::new();
        inner_props.insert("case_id".into(), json!(c.id));
        inner_props.insert("case_name".into(), json!(c.name));
        inner_props.insert("radius_km".into(), json!(inner_km));
        inner_props.insert("area_km2".into(), json!(inner_area));
        inner_features.push(to_feature(&inner_geom, inner_props));

        let mut outer_props = Map::new();
        outer_props.insert("case_id".into(), json!(c.id));
        outer_props.insert("case_name".into(), json!(c.name));
        outer_props.insert("radius_km".into(), json!(outer_km));
        outer_props.insert("area_km2".into(), json!(outer_area));
        outer_features.push(to_feature(&outer_geom, outer_props));

        if let (Some(ib), Some(ob)) = (inner_poly.bounding_rect(), outer_poly.bounding_rect()) {
            global_min_x = global_min_x.min(ob.min().x);
            global_max_x = global_max_x.max(ob.max().x);
            global_min_y = global_min_y.min(ob.min().y);
            global_max_y = global_max_y.max(ob.max().y);
            case_geoms.push((inner_geom, ib, outer_geom, ob));
        }
    }

    // 1. ตรวจสอบพื้นที่ตำบลทับซ้อนแบบขนานทุกคอร์ (Rayon)
    let sub_t_idx = col_idx(&store.areas_columns, &store.areas_mapping.tambon_col);
    let sub_a_idx = col_idx(&store.areas_columns, &store.areas_mapping.amphoe_col);
    let sub_p_idx = col_idx(&store.areas_columns, &store.areas_mapping.province_col);

    let pad = 0.15;
    let context_rect = if !cases.is_empty() && global_min_x <= global_max_x {
        Some(Rect::new(
            Coord {
                x: global_min_x - pad,
                y: global_min_y - pad,
            },
            Coord {
                x: global_max_x + pad,
                y: global_max_y + pad,
            },
        ))
    } else {
        None
    };

    let area_matches: Vec<(usize, u8)> = store
        .areas
        .par_iter()
        .enumerate()
        .filter_map(|(idx, area)| {
            let mut level = 0u8;
            for (inner_geom, inner_bbox, outer_geom, outer_bbox) in &case_geoms {
                if !area.bbox.intersects(outer_bbox) {
                    continue;
                }
                if area.bbox.intersects(inner_bbox) && area.geometry.intersects(inner_geom) {
                    level = 1;
                    break;
                }
                if level == 0 && area.geometry.intersects(outer_geom) {
                    level = 2;
                }
            }
            if level > 0 {
                Some((idx, level))
            } else if let Some(ref crect) = context_rect {
                if area.bbox.intersects(crect) {
                    Some((idx, 0))
                } else {
                    None
                }
            } else {
                None
            }
        })
        .collect();

    let mut hits: Vec<(usize, u8)> = Vec::new();
    let mut context_indices: Vec<usize> = Vec::new();
    for (idx, status) in area_matches {
        if status > 0 {
            hits.push((idx, status));
        } else {
            context_indices.push(idx);
        }
    }

    hits.sort_by(|a, b| {
        let aa = &store.areas[a.0];
        let bb = &store.areas[b.0];
        a.1.cmp(&b.1)
            .then_with(|| attr_at(&aa.attrs, sub_p_idx).cmp(&attr_at(&bb.attrs, sub_p_idx)))
            .then_with(|| attr_at(&aa.attrs, sub_a_idx).cmp(&attr_at(&bb.attrs, sub_a_idx)))
            .then_with(|| attr_at(&aa.attrs, sub_t_idx).cmp(&attr_at(&bb.attrs, sub_t_idx)))
    });

    let mut affected_features = Vec::with_capacity(hits.len());
    let mut summary = Vec::with_capacity(hits.len());
    let mut affected_subdistricts_sum = 0.0;

    for (idx, level) in hits {
        let area = &store.areas[idx];
        let tambon = attr_at(&area.attrs, sub_t_idx);
        let amphoe = attr_at(&area.attrs, sub_a_idx);
        let province = attr_at(&area.attrs, sub_p_idx);
        affected_subdistricts_sum += area.area_km2;

        let zone_label = if level == 1 {
            format!("รัศมี {} กม.", inner_km)
        } else {
            format!("รัศมี {} กม.", outer_km)
        };

        let mut props = Map::new();
        props.insert("level".into(), json!(level));
        props.insert("zone".into(), json!(zone_label));
        props.insert("tambon".into(), json!(tambon));
        props.insert("amphoe".into(), json!(amphoe));
        props.insert("province".into(), json!(province));
        props.insert("area_km2".into(), json!(area.area_km2));

        affected_features.push(to_feature(&area.geometry, props));
        summary.push(AffectedSummary {
            level,
            zone: zone_label,
            tambon,
            amphoe,
            province,
            area_km2: area.area_km2,
        });
    }

    let mut context_features = Vec::with_capacity(context_indices.len());
    for idx in context_indices {
        let area = &store.areas[idx];
        let mut props = Map::new();
        props.insert("tambon".into(), json!(attr_at(&area.attrs, sub_t_idx)));
        props.insert("amphoe".into(), json!(attr_at(&area.attrs, sub_a_idx)));
        props.insert("province".into(), json!(attr_at(&area.attrs, sub_p_idx)));
        props.insert("area_km2".into(), json!(area.area_km2));
        context_features.push(to_feature(&area.geometry, props));
    }

    // 2. ค้นหาหมู่บ้านในรัศมีแบบขนานทุกคอร์ (Rayon)
    let vil_n_idx = col_idx(&store.villages_columns, &store.villages_mapping.name_col);
    let vil_m_idx = col_idx(&store.villages_columns, &store.villages_mapping.moo_col);
    let vil_t_idx = col_idx(&store.villages_columns, &store.villages_mapping.tambon_col);
    let vil_a_idx = col_idx(&store.villages_columns, &store.villages_mapping.amphoe_col);
    let vil_p_idx = col_idx(
        &store.villages_columns,
        &store.villages_mapping.province_col,
    );

    let deg_filter = (outer_km / 100.0) + 0.05;
    let mut village_summary: Vec<VillageSummary> = store
        .villages
        .par_iter()
        .filter_map(|v| {
            let mut best_dist = f64::MAX;
            let mut nearest_case = "";

            for c in &cases {
                if (v.lat - c.lat).abs() > deg_filter || (v.lon - c.lon).abs() > deg_filter {
                    continue;
                }
                let d = haversine_distance_km(c.lat, c.lon, v.lat, v.lon);
                if d < best_dist {
                    best_dist = d;
                    nearest_case = c.id.as_str();
                }
            }

            if best_dist <= outer_km {
                let level = if best_dist <= inner_km { 1 } else { 2 };
                let zone_label = if level == 1 {
                    format!("รัศมี {} กม.", inner_km)
                } else {
                    format!("รัศมี {} กม.", outer_km)
                };

                let raw_name = attr_at(&v.attrs, vil_n_idx);
                let name = raw_name.trim_start_matches("บ้าน").trim().to_string();
                let moo = format_moo(&attr_at(&v.attrs, vil_m_idx));

                Some(VillageSummary {
                    level,
                    zone: zone_label,
                    village: if name.is_empty() { "-".into() } else { name },
                    moo,
                    tambon: attr_at(&v.attrs, vil_t_idx),
                    amphoe: attr_at(&v.attrs, vil_a_idx),
                    province: attr_at(&v.attrs, vil_p_idx),
                    nearest_case: nearest_case.to_string(),
                    distance_km: round2(best_dist),
                    lat: v.lat,
                    lon: v.lon,
                })
            } else {
                None
            }
        })
        .collect();

    village_summary.sort_by(|a, b| {
        a.level
            .cmp(&b.level)
            .then_with(|| a.distance_km.total_cmp(&b.distance_km))
    });

    let mut village_features = Vec::with_capacity(village_summary.len());
    for v in &village_summary {
        let mut props = Map::new();
        props.insert("level".into(), json!(v.level));
        props.insert("zone".into(), json!(v.zone));
        props.insert("village".into(), json!(v.village));
        props.insert("moo".into(), json!(v.moo));
        props.insert("tambon".into(), json!(v.tambon));
        props.insert("amphoe".into(), json!(v.amphoe));
        props.insert("province".into(), json!(v.province));
        props.insert("nearest_case".into(), json!(v.nearest_case));
        props.insert("distance_km".into(), json!(v.distance_km));
        village_features.push(to_feature(
            &Geometry::Point(Point::new(v.lon, v.lat)),
            props,
        ));
    }

    // 3. วิเคราะห์ CSV ชุดที่ 2 (ข้อมูลฟาร์มทั้งหมด) แบบขนานทุกคอร์ (Rayon)
    let mut farm_summary = Vec::new();
    let mut farm_features = Vec::new();
    let mut farm_extra_headers = Vec::new();
    let mut farms_in_inner = 0usize;
    let mut farms_in_outer_ring = 0usize;
    let mut farms_outside = 0usize;
    let mut farms_skipped_rows = 0usize;

    if let Some(farms_csv) = req
        .farms_csv_text
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parsed_farms = parse_flexible_csv(
            farms_csv,
            req.farms_lat_col.as_deref(),
            req.farms_lon_col.as_deref(),
            "FARM",
            "ฟาร์ม",
        )
        .map_err(|msg| {
            (
                StatusCode::BAD_REQUEST,
                format!("CSV ฟาร์มทั้งหมด (ไฟล์ที่ 2): {}", msg),
            )
        })?;

        farms_skipped_rows = parsed_farms.skipped_rows;
        farm_extra_headers = parsed_farms.extra_headers;

        farm_summary = parsed_farms
            .records
            .into_par_iter()
            .map(|f| {
                let mut best_dist = f64::MAX;
                let mut nearest_case = "";

                for c in &cases {
                    let d = haversine_distance_km(c.lat, c.lon, f.lat, f.lon);
                    if d < best_dist {
                        best_dist = d;
                        nearest_case = c.id.as_str();
                    }
                }

                let (level, zone_label) = if best_dist <= inner_km {
                    (1u8, format!("วงใน ≤ {} กม.", inner_km))
                } else if best_dist <= outer_km {
                    (2u8, format!("วงนอก ≤ {} กม.", outer_km))
                } else {
                    (3u8, format!("นอกรัศมี (> {} กม.)", outer_km))
                };

                FarmSummary {
                    level,
                    zone: zone_label,
                    id: f.id,
                    name: f.name,
                    date: f.date,
                    nearest_case: nearest_case.to_string(),
                    distance_km: round2(best_dist),
                    lat: f.lat,
                    lon: f.lon,
                    extra: f.extra,
                }
            })
            .collect();

        for f in &farm_summary {
            match f.level {
                1 => farms_in_inner += 1,
                2 => farms_in_outer_ring += 1,
                _ => farms_outside += 1,
            }
        }

        farm_summary.sort_by(|a, b| {
            a.level
                .cmp(&b.level)
                .then_with(|| a.distance_km.total_cmp(&b.distance_km))
        });

        farm_features.reserve(farm_summary.len());
        for f in &farm_summary {
            let mut props = Map::new();
            props.insert("level".into(), json!(f.level));
            props.insert("zone".into(), json!(f.zone));
            props.insert("id".into(), json!(f.id));
            props.insert("name".into(), json!(f.name));
            props.insert("date".into(), json!(f.date));
            props.insert("nearest_case".into(), json!(f.nearest_case));
            props.insert("distance_km".into(), json!(f.distance_km));
            props.insert("lat".into(), json!(f.lat));
            props.insert("lon".into(), json!(f.lon));
            props.insert("extra".into(), json!(f.extra));
            farm_features.push(to_feature(
                &Geometry::Point(Point::new(f.lon, f.lat)),
                props,
            ));
        }
    }

    // 4. ยุบรวมวงรัศมี (Dissolve) แบบ Parallel Binary-Tree Reduce พร้อมคำนวณพื้นที่ ตร.กม.
    let (
        (inner_dissolved_features, inner_dissolved_km2),
        (outer_dissolved_features, outer_dissolved_km2),
    ) = rayon::join(
        || build_dissolved_features(&inner_polys, inner_km),
        || build_dissolved_features(&outer_polys, outer_km),
    );
    let outer_ring_km2 = round2((outer_dissolved_km2 - inner_dissolved_km2).max(0.0));
    let farms_total = farm_summary.len();

    Ok(AnalyzeResponse {
        points: make_fc(point_features),
        inner_zones: make_fc(inner_features),
        outer_zones: make_fc(outer_features),
        inner_zones_dissolved: make_fc(inner_dissolved_features),
        outer_zones_dissolved: make_fc(outer_dissolved_features),
        affected_areas: make_fc(affected_features),
        context_areas: make_fc(context_features),
        affected_villages: make_fc(village_features),
        farms: make_fc(farm_features),
        summary,
        village_summary,
        farm_summary,
        farm_extra_headers,
        stats: AreaStats {
            inner_km,
            outer_km,
            inner_dissolved_km2,
            outer_dissolved_km2,
            outer_ring_km2,
            affected_subdistricts_km2: round2(affected_subdistricts_sum),
            skipped_rows: parsed_cases.skipped_rows,
            detected_lat_col: parsed_cases.lat_col,
            detected_lon_col: parsed_cases.lon_col,
            farms_total,
            farms_in_inner,
            farms_in_outer_ring,
            farms_outside,
            farms_skipped_rows,
        },
    })
}

/// คำนวณพื้นที่จริง (ตร.กม.) บนผิวทรงรี WGS84 โดยไม่ขึ้นกับทิศทางการเรียงจุด (CW/CCW) และหักรูตรงกลางให้ถูกต้อง
fn polygon_area_km2(poly: &Polygon<f64>) -> f64 {
    let ext = Polygon::new(poly.exterior().clone(), vec![])
        .geodesic_area_signed()
        .abs();
    let holes: f64 = poly
        .interiors()
        .iter()
        .map(|ring| {
            Polygon::new(ring.clone(), vec![])
                .geodesic_area_signed()
                .abs()
        })
        .sum();
    (ext - holes).max(0.0) / 1_000_000.0
}

fn multipolygon_area_km2(mp: &MultiPolygon<f64>) -> f64 {
    mp.0.iter().map(polygon_area_km2).sum()
}

fn geometry_area_km2(geom: &Geometry<f64>) -> f64 {
    match geom {
        Geometry::Polygon(p) => polygon_area_km2(p),
        Geometry::MultiPolygon(mp) => multipolygon_area_km2(mp),
        _ => geom.geodesic_area_signed().abs() / 1_000_000.0,
    }
}

/// ยุบรวมวงรัศมีด้วย Parallel Tree Reduction
fn dissolve_polygons(polys: &[Polygon<f64>]) -> MultiPolygon<f64> {
    if polys.is_empty() {
        return MultiPolygon::new(vec![]);
    }
    polys
        .par_iter()
        .map(|p| MultiPolygon::new(vec![p.clone()]))
        .reduce(
            || MultiPolygon::new(vec![]),
            |a, b| {
                if a.0.is_empty() {
                    b
                } else if b.0.is_empty() {
                    a
                } else {
                    a.union(&b)
                }
            },
        )
}

fn build_dissolved_features(polys: &[Polygon<f64>], radius_km: f64) -> (Vec<Feature>, f64) {
    let dissolved = dissolve_polygons(polys);
    let total_area_km2 = round2(multipolygon_area_km2(&dissolved));
    let total = dissolved.0.len();

    let features = dissolved
        .0
        .into_iter()
        .enumerate()
        .map(|(i, poly)| {
            let poly_area_km2 = round2(polygon_area_km2(&poly));
            let label = if total <= 1 {
                format!("Dissolve รวม {} จุด", polys.len())
            } else {
                format!("Dissolve กลุ่มที่ {}/{}", i + 1, total)
            };

            let mut props = Map::new();
            props.insert("case_id".into(), json!(label));
            props.insert("radius_km".into(), json!(radius_km));
            props.insert("area_km2".into(), json!(poly_area_km2));
            props.insert("dissolved".into(), json!(true));
            to_feature(&Geometry::Polygon(poly), props)
        })
        .collect();

    (features, total_area_km2)
}

/// อ่าน Shapefile พร้อมถอดรหัสภาษาไทยจากไฟล์ .dbf (รองรับทั้ง UTF-8 และ Windows-874 / TIS-620 อัตโนมัติ)
fn read_shapes_and_table<P: AsRef<FsPath>>(
    shp_path: P,
) -> Result<(Vec<(Geometry<f64>, Vec<String>)>, Vec<String>, String), Box<dyn std::error::Error>> {
    let shp_ref = shp_path.as_ref();
    let dbf_path = shp_ref.with_extension("dbf");
    let cpg_path = shp_ref.with_extension("cpg");

    let raw_dbf = parse_raw_dbf(&dbf_path, &cpg_path);

    let mut reader = shapefile::Reader::from_path(shp_ref)?;
    let mut items = Vec::new();
    let mut fallback_cols: Vec<String> = Vec::new();
    let mut raw_idx = 0usize;

    let use_raw_dbf = raw_dbf.is_some();

    for result in reader.iter_shapes_and_records() {
        let (shape, record) = result?;
        let row_idx = raw_idx;
        raw_idx += 1;

        let Ok(geometry) = Geometry::<f64>::try_from(shape) else {
            continue;
        };

        let attrs = if let Some((_, ref rows, _)) = raw_dbf {
            if let Some(row) = rows.get(row_idx) {
                row.clone()
            } else {
                Vec::new()
            }
        } else {
            if fallback_cols.is_empty() {
                fallback_cols = record.as_ref().keys().cloned().collect();
                fallback_cols.sort();
            }
            fallback_cols
                .iter()
                .map(|k| dbase_field_to_string(record.get(k)))
                .collect()
        };

        items.push((geometry, attrs));
    }

    if let Some((columns, _, encoding)) = raw_dbf {
        if use_raw_dbf {
            return Ok((items, columns, encoding));
        }
    }

    Ok((items, fallback_cols, "UTF-8 (fallback)".to_string()))
}

fn parse_raw_dbf(
    dbf_path: &FsPath,
    cpg_path: &FsPath,
) -> Option<(Vec<String>, Vec<Vec<String>>, String)> {
    let data = std::fs::read(dbf_path).ok()?;
    if data.len() < 32 {
        return None;
    }

    let num_records = u32::from_le_bytes(data[4..8].try_into().ok()?) as usize;
    let header_len = u16::from_le_bytes(data[8..10].try_into().ok()?) as usize;
    let record_len = u16::from_le_bytes(data[10..12].try_into().ok()?) as usize;

    if header_len < 33 || header_len > data.len() || record_len < 1 {
        return None;
    }

    let mut fields: Vec<(String, u8, usize)> = Vec::new();
    let mut offset = 32;
    while offset + 32 <= header_len && data[offset] != 0x0D {
        let name_raw = &data[offset..offset + 11];
        let name_end = name_raw.iter().position(|&b| b == 0).unwrap_or(11);
        let name = String::from_utf8_lossy(&name_raw[..name_end])
            .trim()
            .to_string();
        let ftype = data[offset + 11];
        let flen = data[offset + 16] as usize;
        fields.push((name, ftype, flen));
        offset += 32;
    }

    let expected_rec_len: usize = 1 + fields.iter().map(|f| f.2).sum::<usize>();
    if fields.is_empty() || expected_rec_len != record_len {
        return None;
    }

    let mut use_win874 = false;
    if let Ok(cpg_text) = std::fs::read_to_string(cpg_path) {
        let lower = cpg_text.trim().to_lowercase();
        if lower.contains("874") || lower.contains("tis") {
            use_win874 = true;
        }
    }

    if !use_win874 {
        let check_limit = num_records.min(500);
        'scan: for r in 0..check_limit {
            let rec_start = header_len + r * record_len;
            if rec_start + record_len > data.len() {
                break;
            }
            let mut pos = rec_start + 1;
            for (_, _, flen) in &fields {
                let raw = &data[pos..pos + *flen];
                let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
                if std::str::from_utf8(&raw[..end]).is_err() {
                    use_win874 = true;
                    break 'scan;
                }
                pos += *flen;
            }
        }
    }

    let mut rows = Vec::with_capacity(num_records);
    for r in 0..num_records {
        let rec_start = header_len + r * record_len;
        if rec_start + record_len > data.len() {
            break;
        }
        let mut pos = rec_start + 1;
        let mut row = Vec::with_capacity(fields.len());
        for (_, ftype, flen) in &fields {
            let raw = &data[pos..pos + *flen];
            let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
            let slice = &raw[..end];

            let decoded = if use_win874 {
                let (cow, _) = encoding_rs::WINDOWS_874.decode_without_bom_handling(slice);
                cow.trim().to_string()
            } else {
                String::from_utf8_lossy(slice).trim().to_string()
            };

            let val = if (*ftype == b'N' || *ftype == b'F') && decoded.contains('.') {
                if let Ok(num) = decoded.parse::<f64>() {
                    if num.fract() == 0.0 {
                        format!("{}", num as i64)
                    } else {
                        decoded
                    }
                } else {
                    decoded
                }
            } else {
                decoded
            };

            row.push(val);
            pos += *flen;
        }
        rows.push(row);
    }

    let columns = fields.into_iter().map(|(n, _, _)| n).collect();
    let enc_label = if use_win874 {
        "Windows-874 (TIS-620)".to_string()
    } else {
        "UTF-8".to_string()
    };

    Some((columns, rows, enc_label))
}

fn dbase_field_to_string(val: Option<&FieldValue>) -> String {
    match val {
        Some(FieldValue::Character(Some(s))) => s.trim().to_string(),
        Some(FieldValue::Numeric(Some(num))) => {
            if num.fract() == 0.0 {
                format!("{}", *num as i64)
            } else {
                format!("{}", num)
            }
        }
        Some(FieldValue::Integer(num)) => num.to_string(),
        Some(FieldValue::Float(Some(num))) => {
            if num.fract() == 0.0 {
                format!("{}", *num as i64)
            } else {
                format!("{}", num)
            }
        }
        _ => String::new(),
    }
}

fn load_subdistricts<P: AsRef<FsPath>>(
    path: P,
) -> Result<(Vec<AdminArea>, Vec<String>, String, Option<String>), Box<dyn std::error::Error>> {
    let (raw_items, columns, encoding) = read_shapes_and_table(path)?;

    let areas: Vec<AdminArea> = raw_items
        .into_par_iter()
        .filter_map(|(geometry, attrs)| {
            let bbox = geometry.bounding_rect()?;
            let area_km2 = round2(geometry_area_km2(&geometry));
            Some(AdminArea {
                attrs,
                area_km2,
                geometry,
                bbox,
            })
        })
        .collect();

    let warning = areas.first().and_then(|a| {
        if a.bbox.max().x.abs() > 180.0 {
            Some("พิกัดเกิน 180 องศา (อาจเป็น UTM) กรุณา Export เป็น EPSG:4326 ใน QGIS".into())
        } else {
            None
        }
    });

    Ok((areas, columns, encoding, warning))
}

fn load_villages<P: AsRef<FsPath>>(
    path: P,
) -> Result<(Vec<VillagePoint>, Vec<String>, String, Option<String>), Box<dyn std::error::Error>> {
    let (raw_items, columns, encoding) = read_shapes_and_table(path)?;

    let villages: Vec<VillagePoint> = raw_items
        .into_par_iter()
        .filter_map(|(geometry, attrs)| {
            let pt = match geometry {
                Geometry::Point(p) => p,
                Geometry::MultiPoint(mp) => *mp.0.first()?,
                _ => return None,
            };
            Some(VillagePoint {
                attrs,
                lat: pt.y(),
                lon: pt.x(),
            })
        })
        .collect();

    let warning = villages.first().and_then(|v| {
        if v.lon.abs() > 180.0 {
            Some("พิกัดหมู่บ้านยังเป็น UTM (หน่วยเมตร) กรุณา Export เป็น EPSG:4326 ใน QGIS".into())
        } else {
            None
        }
    });

    Ok((villages, columns, encoding, warning))
}

fn load_provinces_basemap<P: AsRef<FsPath>>(
    path: P,
) -> Result<(Vec<ProvinceArea>, Vec<String>, String, Option<String>), Box<dyn std::error::Error>> {
    let (raw_items, columns, encoding) = read_shapes_and_table(path)?;
    let min_dist_sq = 0.004_f64.powi(2);

    let warning = raw_items.first().and_then(|(g, _)| {
        g.bounding_rect().and_then(|bbox| {
            if bbox.max().x.abs() > 180.0 {
                Some("พิกัดจังหวัดเป็น UTM กรุณาใช้ไฟล์ EPSG:4326".into())
            } else {
                None
            }
        })
    });

    let provinces: Vec<ProvinceArea> = raw_items
        .into_par_iter()
        .map(|(geometry, attrs)| ProvinceArea {
            attrs,
            geometry: thin_geometry(&geometry, min_dist_sq),
        })
        .collect();

    Ok((provinces, columns, encoding, warning))
}

fn auto_pick_col(columns: &[String], candidates: &[&str]) -> Option<String> {
    for &cand in candidates {
        let cand_lower = cand.to_lowercase();
        if let Some(found) = columns.iter().find(|c| c.to_lowercase() == cand_lower) {
            return Some(found.clone());
        }
    }
    None
}

fn clean_opt(opt: Option<String>) -> Option<String> {
    opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn col_idx(columns: &[String], col_name: &Option<String>) -> Option<usize> {
    let name = col_name.as_deref()?;
    columns.iter().position(|c| c == name)
}

fn attr_at(attrs: &[String], idx: Option<usize>) -> String {
    idx.and_then(|i| attrs.get(i))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| "-".to_string())
}

fn format_moo(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return "-".to_string();
    }
    if trimmed.len() >= 6 && trimmed.chars().all(|c| c.is_ascii_digit()) {
        let last2 = trimmed[trimmed.len() - 2..].trim_start_matches('0');
        return if last2.is_empty() {
            "-".to_string()
        } else {
            last2.to_string()
        };
    }
    trimmed.to_string()
}

fn format_subdistrict_sample(
    areas: &[AdminArea],
    cols: &[String],
    m: &SubdistrictMapping,
) -> String {
    let Some(first) = areas.first() else {
        return "ไม่มีข้อมูล".into();
    };
    let t = attr_at(&first.attrs, col_idx(cols, &m.tambon_col));
    let a = attr_at(&first.attrs, col_idx(cols, &m.amphoe_col));
    let p = attr_at(&first.attrs, col_idx(cols, &m.province_col));
    format!("ตัวอย่าง: ต.{} อ.{} จ.{}", t, a, p)
}

fn format_village_sample(villages: &[VillagePoint], cols: &[String], m: &VillageMapping) -> String {
    let Some(first) = villages.first() else {
        return "ไม่มีข้อมูล".into();
    };
    let raw_n = attr_at(&first.attrs, col_idx(cols, &m.name_col));
    let n = raw_n.trim_start_matches("บ้าน").trim();
    let moo = format_moo(&attr_at(&first.attrs, col_idx(cols, &m.moo_col)));
    let t = attr_at(&first.attrs, col_idx(cols, &m.tambon_col));
    let a = attr_at(&first.attrs, col_idx(cols, &m.amphoe_col));
    format!("ตัวอย่าง: บ้าน{} หมู่ {} ต.{} อ.{}", n, moo, t, a)
}

fn format_province_sample(
    provinces: &[ProvinceArea],
    cols: &[String],
    m: &ProvinceMapping,
) -> String {
    let Some(first) = provinces.first() else {
        return "ไม่มีข้อมูล".into();
    };
    let p = attr_at(&first.attrs, col_idx(cols, &m.name_col));
    format!("ตัวอย่าง: จ.{} (รวม {} จังหวัด)", p, provinces.len())
}

fn parse_flexible_csv(
    csv_text: &str,
    lat_col_opt: Option<&str>,
    lon_col_opt: Option<&str>,
    id_prefix: &str,
    name_prefix: &str,
) -> Result<ParsedCsv, String> {
    let clean_csv = csv_text.trim_start_matches('\u{feff}');
    let mut rdr = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .flexible(true)
        .from_reader(clean_csv.as_bytes());

    let headers: Vec<String> = rdr
        .headers()
        .map_err(|e| format!("อ่านหัวคอลัมน์ CSV ไม่สำเร็จ: {}", e))?
        .iter()
        .map(|s| s.trim_start_matches('\u{feff}').trim().to_string())
        .collect();

    if headers.is_empty() {
        return Err("ไฟล์ CSV ว่างเปล่า ไม่มีหัวคอลัมน์".into());
    }

    let lat_idx = find_header_index(
        &headers,
        lat_col_opt,
        &[
            "lat",
            "latitude",
            "y",
            "lat_dd",
            "y_coor",
            "y_coord",
            "ละติจูด",
            "พิกัด_y",
            "พิกัด y",
        ],
    )
    .ok_or_else(|| {
        format!(
            "หาคอลัมน์ Latitude ไม่พบ (คอลัมน์ในไฟล์: {:?}) กรุณาเลือกจาก Dropdown",
            headers
        )
    })?;

    let lon_idx = find_header_index(
        &headers,
        lon_col_opt,
        &[
            "lon",
            "lng",
            "long",
            "longitude",
            "x",
            "lon_dd",
            "x_coor",
            "x_coord",
            "ลองจิจูด",
            "พิกัด_x",
            "พิกัด x",
        ],
    )
    .ok_or_else(|| {
        format!(
            "หาคอลัมน์ Longitude ไม่พบ (คอลัมน์ในไฟล์: {:?}) กรุณาเลือกจาก Dropdown",
            headers
        )
    })?;

    let id_idx = find_header_index(
        &headers,
        None,
        &[
            "id",
            "case_id",
            "farm_id",
            "code",
            "no",
            "รหัส",
            "รหัสฟาร์ม",
            "ลำดับ",
        ],
    );
    let name_idx = find_header_index(
        &headers,
        None,
        &[
            "name",
            "farm",
            "farm_name",
            "title",
            "place",
            "location",
            "ชื่อ",
            "ชื่อฟาร์ม",
            "สถานที่",
            "เจ้าของ",
            "เกษตรกร",
        ],
    );
    let date_idx = find_header_index(
        &headers,
        None,
        &[
            "date",
            "report_date",
            "found_date",
            "update_date",
            "วันที่",
            "วันพบโรค",
        ],
    );

    let mut extra_headers = Vec::new();
    for (i, col_name) in headers.iter().enumerate() {
        if i == lat_idx
            || i == lon_idx
            || Some(i) == id_idx
            || Some(i) == name_idx
            || Some(i) == date_idx
        {
            continue;
        }
        extra_headers.push(col_name.clone());
    }

    let mut records = Vec::new();
    let mut skipped_rows = 0usize;

    for result in rdr.records() {
        let Ok(record) = result else {
            skipped_rows += 1;
            continue;
        };

        let lat_str = record.get(lat_idx).unwrap_or("").trim();
        let lon_str = record.get(lon_idx).unwrap_or("").trim();
        let (Ok(lat), Ok(lon)) = (lat_str.parse::<f64>(), lon_str.parse::<f64>()) else {
            skipped_rows += 1;
            continue;
        };

        if !lat.is_finite() || !lon.is_finite() || lat.abs() > 90.0 || lon.abs() > 180.0 {
            skipped_rows += 1;
            continue;
        }

        let seq = records.len() + 1;
        let id = id_idx
            .and_then(|i| record.get(i))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| format!("{}-{:02}", id_prefix, seq));

        let name = name_idx
            .and_then(|i| record.get(i))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| format!("{}ที่ {}", name_prefix, seq));

        let date = date_idx
            .and_then(|i| record.get(i))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| "-".to_string());

        let mut extra = Vec::new();
        for (i, col_name) in headers.iter().enumerate() {
            if i == lat_idx
                || i == lon_idx
                || Some(i) == id_idx
                || Some(i) == name_idx
                || Some(i) == date_idx
            {
                continue;
            }
            if let Some(val) = record.get(i).map(str::trim).filter(|s| !s.is_empty()) {
                extra.push((col_name.clone(), val.to_string()));
            }
        }

        records.push(CaseRecord {
            id,
            name,
            lat,
            lon,
            date,
            extra,
        });
    }

    if records.is_empty() {
        return Err(format!(
            "ไม่พบพิกัด Lat/Lon ที่ถูกต้องในคอลัมน์ '{}' และ '{}' (ข้ามไป {} แถว)",
            headers[lat_idx], headers[lon_idx], skipped_rows
        ));
    }

    Ok(ParsedCsv {
        records,
        skipped_rows,
        lat_col: headers[lat_idx].clone(),
        lon_col: headers[lon_idx].clone(),
        extra_headers,
    })
}

fn find_header_index(
    headers: &[String],
    exact_choice: Option<&str>,
    candidates: &[&str],
) -> Option<usize> {
    if let Some(choice) = exact_choice.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(idx) = headers.iter().position(|h| h == choice) {
            return Some(idx);
        }
        let lower = choice.to_lowercase();
        if let Some(idx) = headers.iter().position(|h| h.to_lowercase() == lower) {
            return Some(idx);
        }
    }
    for &cand in candidates {
        let cand_lower = cand.to_lowercase();
        if let Some(idx) = headers.iter().position(|h| h.to_lowercase() == cand_lower) {
            return Some(idx);
        }
    }
    None
}

fn round2(val: f64) -> f64 {
    (val * 100.0).round() / 100.0
}

fn haversine_distance_km(lat1_deg: f64, lon1_deg: f64, lat2_deg: f64, lon2_deg: f64) -> f64 {
    let lat1 = lat1_deg.to_radians();
    let lat2 = lat2_deg.to_radians();
    let dlat = (lat2_deg - lat1_deg).to_radians();
    let dlon = (lon2_deg - lon1_deg).to_radians();

    let a = (dlat / 2.0).sin().powi(2) + lat1.cos() * lat2.cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
    (EARTH_RADIUS_M * c) / 1000.0
}

/// สร้าง Polygon วงกลมบนผิวโลก (Geodesic) เรียงจุดแบบทวนเข็มนาฬิกาตามมาตรฐาน GeoJSON
fn create_geodesic_circle(
    lat_deg: f64,
    lon_deg: f64,
    radius_m: f64,
    segments: usize,
) -> Polygon<f64> {
    let lat1 = lat_deg.to_radians();
    let lon1 = lon_deg.to_radians();
    let angular_dist = radius_m / EARTH_RADIUS_M;

    let mut coords = Vec::with_capacity(segments + 1);
    for i in 0..segments {
        let bearing = -((i as f64 / segments as f64) * 2.0 * std::f64::consts::PI);
        let lat2 = (lat1.sin() * angular_dist.cos()
            + lat1.cos() * angular_dist.sin() * bearing.cos())
        .asin();
        let lon2 = lon1
            + (bearing.sin() * angular_dist.sin() * lat1.cos())
                .atan2(angular_dist.cos() - lat1.sin() * lat2.sin());

        coords.push(Coord {
            x: lon2.to_degrees(),
            y: lat2.to_degrees(),
        });
    }
    if let Some(&first) = coords.first() {
        coords.push(first);
    }

    Polygon::new(LineString::from(coords), vec![])
}

fn thin_ring(ring: &LineString<f64>, min_dist_sq: f64) -> LineString<f64> {
    let pts = &ring.0;
    if pts.len() <= 6 {
        return ring.clone();
    }
    let mut out = Vec::with_capacity(pts.len() / 2);
    out.push(pts[0]);
    let mut last = pts[0];

    for &p in &pts[1..pts.len() - 1] {
        let dx = p.x - last.x;
        let dy = p.y - last.y;
        if dx * dx + dy * dy >= min_dist_sq {
            out.push(p);
            last = p;
        }
    }
    out.push(*pts.last().unwrap());

    if out.len() < 4 {
        ring.clone()
    } else {
        LineString::from(out)
    }
}

fn thin_geometry(geom: &Geometry<f64>, min_dist_sq: f64) -> Geometry<f64> {
    match geom {
        Geometry::Polygon(p) => {
            let ext = thin_ring(p.exterior(), min_dist_sq);
            let ints = p
                .interiors()
                .iter()
                .map(|r| thin_ring(r, min_dist_sq))
                .collect();
            Geometry::Polygon(Polygon::new(ext, ints))
        }
        Geometry::MultiPolygon(mp) => {
            let polys =
                mp.0.iter()
                    .map(|p| {
                        let ext = thin_ring(p.exterior(), min_dist_sq);
                        let ints = p
                            .interiors()
                            .iter()
                            .map(|r| thin_ring(r, min_dist_sq))
                            .collect();
                        Polygon::new(ext, ints)
                    })
                    .collect();
            Geometry::MultiPolygon(MultiPolygon::new(polys))
        }
        other => other.clone(),
    }
}

fn to_feature(geom: &Geometry<f64>, properties: Map<String, Value>) -> Feature {
    Feature {
        bbox: None,
        geometry: Some(geojson::Geometry::new(geojson::Value::from(geom))),
        id: None,
        properties: Some(properties),
        foreign_members: None,
    }
}

fn make_fc(features: Vec<Feature>) -> FeatureCollection {
    FeatureCollection {
        bbox: None,
        features,
        foreign_members: None,
    }
}
