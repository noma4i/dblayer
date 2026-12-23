use super::*;

const GATE_TEMPLATE: &str = "    let task = Task {\n    }\n    let handle = foo(\n        free: uniffiForeignFutureDroppedCallback\n    )\n";

const FFI_IMPORT: &str = "#if canImport(dblayerFFI)\nimport dblayerFFI\n#endif\n";
const BUFFER_LIFT: &str = "public func FfiConverterTypeCellEntry_lift(_ buf: RustBuffer) throws -> CellEntry {\n";
const BUFFER_LOWER: &str = "public func FfiConverterTypeCellEntry_lower(_ value: CellEntry) -> RustBuffer {\n";
const HANDLE_PAIR: &str = "public func FfiConverterTypeCloudPort_lift(_ handle: UInt64) throws -> CloudPort {\n}\npublic func FfiConverterTypeCloudPort_lower(_ value: CloudPort) -> UInt64 {\n}\n";

const CANCELLABLE: [&str; 4] = [
    "uniffi_dblayer_fn_method_database_call(",
    "uniffi_dblayer_fn_method_database_session_call(",
    "uniffi_dblayer_fn_method_database_interrupted_session_answer(",
    "uniffi_dblayer_fn_func_fetch_server_config(",
];
const CLOSE: &str = "uniffi_dblayer_fn_method_database_close_database(";
const CANCEL: &str = "            cancelFunc: ffi_dblayer_rust_future_cancel_rust_buffer,\n";

fn opener(symbol: &str) -> String { format!("        try  await uniffiRustCallAsync(\n                {symbol}\n") }

fn poll(result: &str) -> String { format!("            pollFunc: ffi_dblayer_rust_future_poll_{result},\n") }

fn wrapper(symbol: &str, result: &str) -> String { opener(symbol) + &poll(result) }

fn swift_template() -> String {
    let calls = CANCELLABLE.map(|symbol| wrapper(symbol, "rust_buffer")).concat() + &wrapper(CLOSE, "void");
    format!("head\n{FFI_IMPORT}{BUFFER_LIFT}}}\n{BUFFER_LOWER}}}\n{HANDLE_PAIR}fileprivate func uniffiRustCallAsync<F, T>(\n    old\n// Callback handlers for an async calls.\n{calls}fatalError(\"Cancellation not supported yet\")\n{GATE_TEMPLATE}{GATE_TEMPLATE}public enum Plain {{\n}}\npublic indirect enum Tree {{\n}}\nprivate enum Hidden {{\n}}\npublic \nenum DbError: Error {{\n    case Interrupted(detail: String, discardReason: DiscardReason?\n    )\n        String(reflecting: self)\n}}\n#if compiler(>=6)\n")
}

fn kotlin_template(methods: usize) -> String {
    let mut text = String::from("        Native.register(UniffiLib::class.java, findLibraryName(componentName = \"dblayer\"))\n");
    for _ in 0..2 {
        text.push_str("    val job = GlobalScope.launch coroutineBlock@ {\n    uniffiOutDroppedCallback.uniffiSetValue(UniffiForeignFutureDroppedCallbackStruct(handle, uniffiForeignFutureDroppedCallbackImpl))\n");
    }
    text.push_str("        uniffiContinuationHandleMap.remove(data).resume(pollResult)\n    external fun ffi_dblayer_rustbuffer_alloc(`size`: Long,uniffi_out_err: UniffiRustCallStatus, \n");
    text.push_str(r#"    class Interrupted(
        val `detail`: kotlin.String,
        val `discardReason`: DiscardReason?
        ) : DbException() {
        override val message
            get() = "detail=${ `detail` }, discardReason=${ `discardReason` }"
    }
"#);
    for index in 0..methods {
        let (kind, call) = match index % 3 {
            0 => ("RustBuffer", "uniffiTraitInterfaceCallAsyncWithError"),
            1 => ("Void", "uniffiTraitInterfaceCallAsync"),
            _ => ("I8", "uniffiTraitInterfaceCallAsync"),
        };
        text.push_str(&format!("    fun callback(`uniffiFutureCallback`: UniffiForeignFutureComplete{kind},)\n        override fun callback(`uniffiFutureCallback`: UniffiForeignFutureComplete{kind},) {{\n            {call}(\n"));
    }
    text
}

#[test]
fn bridge_prop_generated_swift_gate_and_runtime_come_from_the_generator() {
    let patched = swift(&swift_template()).unwrap();
    assert_eq!(count_lines(&patched, "    gate.finish()"), 2);
    assert_eq!(count_lines(&patched, "final class RustFutureHandle: @unchecked Sendable {"), 1);
    for symbol in CANCELLABLE {
        assert_eq!(patched.matches(&(opener(symbol) + CANCEL + &poll("rust_buffer"))).count(), 1, "{symbol}");
    }
    assert_eq!(patched.matches(&wrapper(CLOSE, "void")).count(), 1);
    assert!(patched.contains("throw CancellationError()"));
    assert_eq!(count_lines(&patched, "@frozen public enum Plain {"), 1);
    assert_eq!(count_lines(&patched, "@frozen public indirect enum Tree {"), 1);
    assert_eq!(count_lines(&patched, "private enum Hidden {"), 1);
    assert_eq!(patched.matches("\n@frozen public \nenum DbError: Error {\n").count(), 1);
    assert_eq!(patched.matches("@frozen").count(), 3);
    for (shape, drifted) in [("public enum Plain", "public final enum Plain"), ("public \nenum DbError", "enum DbError"), ("public indirect enum Tree", "public \nindirect enum Tree")] {
        let drifted = swift_template().replacen(shape, drifted, 1);
        assert!(swift(&drifted).unwrap_err().contains("the UniFFI template changed"), "{shape}");
    }
}

#[test]
fn bridge_prop_generated_swift_cancellation_refuses_a_missing_or_duplicated_wrapper() {
    for (index, symbol) in CANCELLABLE.into_iter().enumerate() {
        let other = CANCELLABLE[(index + 1) % CANCELLABLE.len()];
        for (replacement, refusal) in [
            (wrapper(CLOSE, "void"), format!("missing Swift wrapper for `{symbol}`")),
            (wrapper(other, "rust_buffer"), format!("duplicate Swift wrapper for `{other}`")),
            (opener(symbol), format!("no poll function for `{symbol}`")),
        ] {
            let drifted = swift_template().replacen(&wrapper(symbol, "rust_buffer"), &replacement, 1);
            let error = swift(&drifted).unwrap_err();
            assert!(error.starts_with(&refusal), "{error}");
        }
    }
}

#[test]
fn bridge_prop_generated_swift_keeps_the_ffi_module_out_of_its_interface() {
    let patched = swift(&swift_template()).unwrap();
    assert_eq!(count_lines(&patched, "internal import dblayerFFI"), 1);
    assert!(!patched.contains("canImport(dblayerFFI)"));
    for line in [BUFFER_LIFT, BUFFER_LOWER] {
        assert_eq!(patched.matches(&line.replacen("public", "internal", 1)).count(), 1, "{line}");
        assert!(!patched.contains(line), "{line}");
    }
    assert!(patched.contains(HANDLE_PAIR));
    for removed in [&[FFI_IMPORT][..], &[BUFFER_LIFT], &[BUFFER_LOWER], &[BUFFER_LIFT, BUFFER_LOWER]] {
        let drifted = removed.iter().fold(swift_template(), |template, part| template.replacen(part, "", 1));
        assert!(swift(&drifted).unwrap_err().contains("the UniFFI template changed"), "{removed:?}");
    }
}

#[test]
fn bridge_prop_generated_kotlin_patches_name_every_place_they_change() {
    for methods in [6, 9] {
        let patched = kotlin(&kotlin_template(methods)).unwrap();
        assert_eq!(count_lines(&patched, "        ProcessOwner.claim()"), 1);
        assert_eq!(count_lines(&patched, "    job.start()"), 2);
        assert_eq!(patched.matches("            val uniffiFutureCallback = UniffiForeignFutureAnswer").count(), methods);
        assert_eq!(patched.matches("            val uniffiFutureCallback = UniffiForeignFutureAnswerI8").count(), methods / 3);
        assert!(patched.contains("external fun dblayer_complete_foreign_future_i8("));
        assert_eq!(count_lines(&patched, "internal object RuntimeLane {"), 1);
        assert_eq!(count_lines(&patched, "internal object ProcessOwner {"), 1);
    }
}

#[test]
fn bridge_prop_generated_a_changed_template_is_refused() {
    let drifted = kotlin_template(6).replacen("        Native.register(UniffiLib::class.java, findLibraryName(componentName = \"dblayer\"))\n", "", 1);
    assert!(kotlin(&drifted).unwrap_err().contains("the UniFFI template changed"));
    let drifted = kotlin_template(9).replacen("    fun callback(`uniffiFutureCallback`: UniffiForeignFutureCompleteRustBuffer,)\n", "", 1);
    assert!(kotlin(&drifted).is_err());
    let drifted = swift_template().replacen("    let task = Task {\n", "", 1);
    assert!(swift(&drifted).unwrap_err().contains("the UniFFI template changed"));
}
