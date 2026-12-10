//! C-ABI FFI boundary stub for embedding `acpd-core` into `polyglot-client` Desktop.

#![deny(unsafe_op_in_unsafe_fn)]

use std::ffi::{c_char, CStr, CString};

use acpd_core::provider::load_provider_manifest_str;
use acpd_core::HUB_PROTOCOL_VERSION;

/// Opaque handle representing an embedded `polyglot-acpd` engine instance.
#[derive(Debug, Default)]
pub struct AcpdHandle {
    pub protocol_version: u32,
}

/// Returns the supported Polyglot Node/Hub Protocol version (`1`).
#[no_mangle]
pub extern "C" fn acpd_protocol_version() -> u32 {
    HUB_PROTOCOL_VERSION
}

/// Allocates a new embedded [`AcpdHandle`]. Caller owns the pointer and must
/// release it via [`acpd_destroy`].
#[no_mangle]
pub extern "C" fn acpd_create() -> *mut AcpdHandle {
    Box::into_raw(Box::new(AcpdHandle {
        protocol_version: HUB_PROTOCOL_VERSION,
    }))
}

/// Releases an [`AcpdHandle`] created by [`acpd_create`].
///
/// # Safety
/// `handle` must be either null or a valid pointer previously returned by
/// [`acpd_create`] that has not already been destroyed.
#[no_mangle]
pub unsafe extern "C" fn acpd_destroy(handle: *mut AcpdHandle) {
    if !handle.is_null() {
        drop(unsafe { Box::from_raw(handle) });
    }
}

/// Parses a YAML provider manifest string and returns a newly allocated UTF-8
/// JSON representation (`{"ok":true,"manifest":...}` or `{"ok":false,"error":...}`).
///
/// Caller must free the returned pointer using [`acpd_free_string`].
///
/// # Safety
/// `yaml` must be a valid, null-terminated UTF-8 C string pointer (or null).
#[no_mangle]
pub unsafe extern "C" fn acpd_parse_provider_manifest_json(yaml: *const c_char) -> *mut c_char {
    let payload = if yaml.is_null() {
        serde_json::json!({ "ok": false, "error": "yaml pointer was null" })
    } else {
        match unsafe { CStr::from_ptr(yaml) }.to_str() {
            Ok(text) => match load_provider_manifest_str(text, "<ffi>") {
                Ok(manifest) => serde_json::json!({ "ok": true, "manifest": manifest }),
                Err(err) => serde_json::json!({ "ok": false, "error": err.to_string() }),
            },
            Err(err) => serde_json::json!({ "ok": false, "error": err.to_string() }),
        }
    };
    let encoded = payload.to_string();
    CString::new(encoded)
        .unwrap_or_else(|_| {
            CString::new(r#"{"ok":false,"error":"interior nul byte"}"#)
                .expect("static fallback has no nul byte")
        })
        .into_raw()
}

/// Frees a UTF-8 C string previously allocated by an `acpd_*` FFI call.
///
/// # Safety
/// `ptr` must be either null or a pointer returned by an `acpd_*` function
/// documented as freeing via `acpd_free_string`.
#[no_mangle]
pub unsafe extern "C" fn acpd_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { CString::from_raw(ptr) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};

    use super::*;

    #[test]
    fn handle_lifecycle_and_version() {
        assert_eq!(acpd_protocol_version(), 1);
        let handle = acpd_create();
        assert!(!handle.is_null());
        unsafe { acpd_destroy(handle) };
    }

    #[test]
    fn parses_yaml_manifest_over_c_abi() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let input = CString::new(yaml).expect("valid CString");
        let raw_out = unsafe { acpd_parse_provider_manifest_json(input.as_ptr()) };
        assert!(!raw_out.is_null());
        let json_str = unsafe { CStr::from_ptr(raw_out) }
            .to_str()
            .expect("valid UTF-8")
            .to_string();
        unsafe { acpd_free_string(raw_out) };

        let parsed: serde_json::Value = serde_json::from_str(&json_str).expect("valid JSON");
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["manifest"]["id"], "agy");
    }
}
