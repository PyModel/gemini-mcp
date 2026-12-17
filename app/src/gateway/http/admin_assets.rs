pub const ADMIN_JS_FILES: &[&str] = &[
    "app.js",
    "select.js",
    "overview-accounts.js",
    "operations.js",
    "keys.js",
    "model-mappings.js",
    "demo-boot.js",
];

pub const ADMIN_CSS_FILES: &[&str] = &[
    "operations.css",
    "accounts.css",
    "accounts-drawer.css",
    "select.css",
    "styles.css",
];

const ADMIN_INDEX_HTML: &[u8] = include_bytes!("../../../assets/admin/index.html");
const ADMIN_ICON_SVG: &[u8] = include_bytes!("../../../assets/admin/icon.svg");

// Preserve a single script scope and the CSS cascade at the existing public URLs.
const ADMIN_APP_JS: &[u8] = concat!(
    include_str!("../../../assets/admin/app.js"),
    include_str!("../../../assets/admin/select.js"),
    include_str!("../../../assets/admin/overview-accounts.js"),
    include_str!("../../../assets/admin/operations.js"),
    include_str!("../../../assets/admin/keys.js"),
    include_str!("../../../assets/admin/model-mappings.js"),
    include_str!("../../../assets/admin/demo-boot.js"),
)
.as_bytes();

const ADMIN_STYLES_CSS: &[u8] = concat!(
    include_str!("../../../assets/admin/operations.css"),
    include_str!("../../../assets/admin/accounts.css"),
    include_str!("../../../assets/admin/accounts-drawer.css"),
    include_str!("../../../assets/admin/select.css"),
    include_str!("../../../assets/admin/styles.css"),
)
.as_bytes();

pub(super) fn static_admin_asset(path: &str) -> Option<(&'static str, &'static [u8])> {
    match path {
        "/admin/" | "/admin/index.html" => Some(("text/html; charset=utf-8", ADMIN_INDEX_HTML)),
        "/admin/app.js" => Some(("text/javascript; charset=utf-8", ADMIN_APP_JS)),
        "/admin/styles.css" => Some(("text/css; charset=utf-8", ADMIN_STYLES_CSS)),
        "/admin/icon.svg" | "/favicon.ico" => {
            Some(("image/svg+xml; charset=utf-8", ADMIN_ICON_SVG))
        }
        _ => None,
    }
}
