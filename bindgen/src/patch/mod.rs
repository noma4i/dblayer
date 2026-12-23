//! The edits the repository makes to the UniFFI output of each platform. Every edit states how many places it changes and fails when the template differs.
use std::collections::BTreeSet;
use std::fmt::Write as _;

#[cfg(test)]
mod tests;

const SWIFT_RUNTIME: &str = include_str!("swift_runtime.inc");
const SWIFT_ASYNC: &str = include_str!("swift_async.inc");
const KOTLIN_RUNTIME: &str = include_str!("kotlin_runtime.inc");

fn count_lines(source: &str, line: &str) -> usize { source.lines().filter(|candidate| *candidate == line).count() }

fn expect_lines(source: &str, line: &str, expected: usize) -> Result<(), String> {
    let found = count_lines(source, line);
    if found == expected { Ok(()) } else { Err(format!("expected {expected} lines `{line}`, found {found}: the UniFFI template changed")) }
}

pub fn swift(source: &str) -> Result<String, String> {
    let (prefix, tail) = source.split_once("fileprivate func uniffiRustCallAsync<F, T>(").ok_or("missing UniFFI Swift async function")?;
    let (_, suffix) = tail.split_once("// Callback handlers for an async calls.").ok_or("missing UniFFI Swift async callback")?;
    let source = format!("{prefix}{SWIFT_RUNTIME}{SWIFT_ASYNC}// Callback handlers for an async calls.{suffix}");
    if source.matches("fatalError(\"Cancellation not supported yet\")").count() != 1 { return Err("unexpected UniFFI Swift cancellation status".into()); }
    let source = source.replace("fatalError(\"Cancellation not supported yet\")", "throw CancellationError()");
    let source = cancellable_calls(&source)?;
    let source = foreign_future_gate(&source)?;
    internal_ffi(&frozen_enums(&swift_interrupted(&source)?)?)
}

fn internal_ffi(source: &str) -> Result<String, String> {
    let import = "#if canImport(dblayerFFI)\nimport dblayerFFI\n#endif\n";
    if source.matches(import).count() != 1 { return Err("expected one dblayerFFI import block: the UniFFI template changed".into()); }
    let source = source.replace(import, "internal import dblayerFFI\n");
    let mut output = String::new();
    let (mut lifts, mut lowers) = (BTreeSet::new(), BTreeSet::new());
    for line in source.split_inclusive('\n') {
        if let Some((name, signature)) = line.strip_prefix("public func FfiConverter").and_then(|rest| rest.split_once('(')) {
            let pair = name.strip_suffix("_lift").map(|kind| (&mut lifts, kind)).or_else(|| name.strip_suffix("_lower").map(|kind| (&mut lowers, kind)));
            if let Some((found, kind)) = pair.filter(|_| signature.contains("RustBuffer")) {
                found.insert(kind);
                output.push_str("internal");
                output.push_str(&line["public".len()..]);
                continue;
            }
        }
        output.push_str(line);
    }
    if lifts.is_empty() || lifts != lowers { return Err("unmatched Swift RustBuffer converters: the UniFFI template changed".into()); }
    Ok(output)
}

fn frozen_enums(source: &str) -> Result<String, String> {
    let mut output = String::new();
    let mut lines = source.split_inclusive('\n').peekable();
    let mut db_error = false;
    while let Some(line) = lines.next() {
        let words: Vec<&str> = line.split_whitespace().collect();
        let next = lines.peek().copied().unwrap_or_default();
        let split = words == ["public"] && next.starts_with("enum ");
        if split || matches!(words.as_slice(), ["public", "enum", ..] | ["public", "indirect", "enum", ..]) {
            db_error |= split && next.starts_with("enum DbError: ");
            output.push_str("@frozen ");
        } else if (words.contains(&"public") && words.contains(&"enum")) || (words == ["public"] && next.split_whitespace().any(|word| word == "enum")) {
            return Err(format!("unexpected public enum shape `{}`: the UniFFI template changed", line.trim()));
        }
        output.push_str(line);
    }
    if db_error { Ok(output) } else { Err("missing public Swift DbError: the UniFFI template changed".into()) }
}

fn swift_interrupted(source: &str) -> Result<String, String> {
    let declaration = "    case Interrupted(detail: String, discardReason: DiscardReason?";
    expect_lines(source, declaration, 1)?;
    let source = source.replace(declaration, "    case Interrupted(detail: String, discardReason: DiscardReason? = nil");
    let (prefix, tail) = source.split_once("enum DbError: ").ok_or("missing Swift DbError")?;
    let (body, suffix) = tail.split_once("\n#if compiler(>=6)").ok_or("missing Swift DbError end")?;
    let description = "        String(reflecting: self)";
    expect_lines(body, description, 1)?;
    let body = body.replace(description, "        if case let .Interrupted(detail, _) = self { return \"\\(String(reflecting: Self.self)).Interrupted(detail: \\(String(reflecting: detail)))\" }\n        return String(reflecting: self)");
    Ok(format!("{prefix}enum DbError: {body}\n#if compiler(>=6){suffix}"))
}

fn cancellable_calls(source: &str) -> Result<String, String> {
    let mut output = String::new();
    let symbols = ["uniffi_dblayer_fn_method_database_call(", "uniffi_dblayer_fn_method_database_session_call(", "uniffi_dblayer_fn_method_database_interrupted_session_answer(", "uniffi_dblayer_fn_func_fetch_server_config("];
    let no_poll = |symbol: &str| format!("no poll function for `{symbol}`: the UniFFI template changed");
    let mut matched = BTreeSet::new();
    let mut pending = None;
    for line in source.split_inclusive('\n') {
        if let Some(symbol) = pending.filter(|_| line.contains("uniffiRustCallAsync(") || line.contains("uniffi_dblayer_fn_")) { return Err(no_poll(symbol)); }
        if let Some(symbol) = symbols.into_iter().find(|symbol| line.contains(symbol)) {
            if !matched.insert(symbol) { return Err(format!("duplicate Swift wrapper for `{symbol}`: the UniFFI template changed")); }
            pending = Some(symbol);
        }
        if let Some((indent, result)) = line.split_once("pollFunc: ffi_dblayer_rust_future_poll_") {
            if pending.take().is_some() { let _ = write!(output, "{indent}cancelFunc: ffi_dblayer_rust_future_cancel_{result}"); }
        }
        output.push_str(line);
    }
    if let Some(symbol) = pending { return Err(no_poll(symbol)); }
    if let Some(symbol) = symbols.into_iter().find(|symbol| !matched.contains(symbol)) { return Err(format!("missing Swift wrapper for `{symbol}`: the UniFFI template changed")); }
    Ok(output)
}

fn foreign_future_gate(source: &str) -> Result<String, String> {
    let task = "    let task = Task {";
    let free = "        free: uniffiForeignFutureDroppedCallback";
    expect_lines(source, task, 2)?;
    expect_lines(source, free, 2)?;
    let mut output = String::new();
    let mut after_free = false;
    for line in source.lines() {
        if line == task {
            output.push_str("    let (gateStream, gate) = AsyncStream<Void>.makeStream()\n");
            output.push_str(line);
            output.push_str("\n        for await _ in gateStream { break }\n");
            continue;
        }
        if after_free {
            after_free = false;
            if line == "    )" {
                output.push_str(line);
                output.push_str("\n    gate.yield()\n    gate.finish()\n");
                continue;
            }
        }
        output.push_str(line);
        output.push('\n');
        if line == free { after_free = true; }
    }
    expect_lines(&output, "    gate.finish()", 2)?;
    Ok(output)
}

pub fn kotlin(source: &str) -> Result<String, String> {
    let marker = "        Native.register(UniffiLib::class.java, findLibraryName(componentName = \"dblayer\"))";
    expect_lines(source, marker, 1)?;
    let launch = "    val job = GlobalScope.launch coroutineBlock@ {";
    let publish = "    uniffiOutDroppedCallback.uniffiSetValue(UniffiForeignFutureDroppedCallbackStruct(handle, uniffiForeignFutureDroppedCallbackImpl))";
    expect_lines(source, launch, 2)?;
    expect_lines(source, publish, 2)?;
    let wake = "        uniffiContinuationHandleMap.remove(data).resume(pollResult)";
    expect_lines(source, wake, 1)?;
    let mut output = String::new();
    for line in source.lines() {
        if line == marker {
            output.push_str("        ProcessOwner.claim()\n");
        } else if line == launch {
            output.push_str("    val job = GlobalScope.launch(start = kotlinx.coroutines.CoroutineStart.LAZY) coroutineBlock@ {\n");
            continue;
        } else if line == publish {
            output.push_str(line);
            output.push_str("\n    uniffiOutDroppedCallback.write()\n    uniffiOutDroppedCallback.setAutoWrite(false)\n    job.start()\n");
            continue;
        } else if line == wake {
            output.push_str("        RuntimeLane.enqueue { uniffiContinuationHandleMap.remove(data).resume(pollResult) }\n");
            continue;
        }
        output.push_str(line);
        output.push('\n');
    }
    let output = scalar_completions(&output)?;
    let output = kotlin_interrupted(&output)?;
    Ok(format!("{output}{KOTLIN_RUNTIME}"))
}

fn kotlin_interrupted(source: &str) -> Result<String, String> {
    let (prefix, tail) = source.split_once("    class Interrupted(").ok_or("missing Kotlin Interrupted")?;
    let (body, suffix) = tail.split_once("\n    }").ok_or("missing Kotlin Interrupted end")?;
    let field = "        val `discardReason`: DiscardReason?";
    let message = "            get() = \"detail=${ `detail` }, discardReason=${ `discardReason` }\"";
    expect_lines(body, field, 1)?;
    expect_lines(body, message, 1)?;
    let body = body.replace(field, "        val `discardReason`: DiscardReason? = null").replace(message, "            get() = \"detail=${ `detail` }\"");
    Ok(format!("{prefix}    class Interrupted({body}\n    }}{suffix}"))
}

fn scalar_completions(source: &str) -> Result<String, String> {
    let pattern = "`uniffiFutureCallback`: UniffiForeignFutureComplete";
    let alloc = "    external fun ffi_dblayer_rustbuffer_alloc(`size`: Long,uniffi_out_err: UniffiRustCallStatus, ";
    let buffer = "`uniffiFutureCallback`: UniffiForeignFutureCompleteRustBuffer,";
    let unit = "`uniffiFutureCallback`: UniffiForeignFutureCompleteVoid,";
    let i8 = "`uniffiFutureCallback`: UniffiForeignFutureCompleteI8,";
    let methods = source.lines().filter(|line| {
        let call = line.trim_start();
        call.len() < line.len() && (call.starts_with("uniffiTraitInterfaceCallAsync(") || call.starts_with("uniffiTraitInterfaceCallAsyncWithError("))
    }).count();
    if methods == 0 { return Err("no async trait calls found in dblayer.kt, the UniFFI template changed".into()); }
    if source.matches(pattern).count() != methods * 2 || source.matches(buffer).count() + source.matches(unit).count() + source.matches(i8).count() != methods * 2 { return Err("unexpected UniffiForeignFutureComplete parameters in dblayer.kt, the UniFFI template changed".into()); }
    let declarations = source.lines().filter(|line| line.trim_start().starts_with("fun callback(") && (line.contains(buffer) || line.contains(unit) || line.contains(i8))).count();
    let overrides = source.lines().filter(|line| line.starts_with("        override fun callback(") && (line.contains(buffer) || line.contains(unit) || line.contains(i8))).count();
    if declarations != methods || overrides != methods { return Err("unexpected async callback declarations or overrides in dblayer.kt, the UniFFI template changed".into()); }
    expect_lines(source, alloc, 1)?;
    let pointer = "`uniffiFuturePointer`: Pointer?,";
    let mut output = String::new();
    let mut kind = "";
    for line in source.lines() {
        let mut line = line.to_string();
        if line == alloc {
            output.push_str("    external fun dblayer_complete_foreign_future_buffer(`callback`: Pointer?,`handle`: Long,`returnValue`: RustBuffer.ByValue,`code`: Byte,`errorBuf`: RustBuffer.ByValue,): Unit\n");
            output.push_str("    external fun dblayer_complete_foreign_future_unit(`callback`: Pointer?,`handle`: Long,`code`: Byte,`errorBuf`: RustBuffer.ByValue,): Unit\n");
            output.push_str("    external fun dblayer_complete_foreign_future_i8(`callback`: Pointer?,`handle`: Long,`returnValue`: Byte,`code`: Byte,`errorBuf`: RustBuffer.ByValue,): Unit\n");
        }
        if line.contains(buffer) { line = line.replacen(buffer, pointer, 1); kind = "RustBuffer"; }
        if line.contains(unit) { line = line.replacen(unit, pointer, 1); kind = "Void"; }
        if line.contains(i8) { line = line.replacen(i8, pointer, 1); kind = "I8"; }
        output.push_str(&line);
        output.push('\n');
        if line.starts_with("        override fun callback(") && line.contains("`uniffiFuturePointer`") {
            let _ = writeln!(output, "            val uniffiFutureCallback = UniffiForeignFutureAnswer{kind}(uniffiFuturePointer)");
        }
        if !line.contains("uniffiFuturePointer") { kind = ""; }
    }
    output.push_str(ANSWERS);
    if output.matches(pointer).count() != methods * 2 { return Err("unexpected number of uniffiFuturePointer parameters in dblayer.kt".into()); }
    if output.lines().filter(|line| line.starts_with("            val uniffiFutureCallback = UniffiForeignFutureAnswer")).count() != methods { return Err("unexpected number of UniffiForeignFutureAnswer values in dblayer.kt".into()); }
    if output.matches("external fun dblayer_complete_foreign_future_").count() != 3 { return Err("the scalar completion declarations were not inserted into dblayer.kt".into()); }
    Ok(output)
}

const ANSWERS: &str = "
internal class UniffiForeignFutureAnswerRustBuffer(private val pointer: Pointer?) {
    fun callback(`callbackData`: Long,`result`: UniffiForeignFutureResultRustBuffer.UniffiByValue,) {
        UniffiLib.dblayer_complete_foreign_future_buffer(pointer, callbackData, result.`returnValue`, result.`callStatus`.code, result.`callStatus`.error_buf)
    }
}

internal class UniffiForeignFutureAnswerVoid(private val pointer: Pointer?) {
    fun callback(`callbackData`: Long,`result`: UniffiForeignFutureResultVoid.UniffiByValue,) {
        UniffiLib.dblayer_complete_foreign_future_unit(pointer, callbackData, result.`callStatus`.code, result.`callStatus`.error_buf)
    }
}

internal class UniffiForeignFutureAnswerI8(private val pointer: Pointer?) {
    fun callback(`callbackData`: Long,`result`: UniffiForeignFutureResultI8.UniffiByValue,) {
        UniffiLib.dblayer_complete_foreign_future_i8(pointer, callbackData, result.`returnValue`, result.`callStatus`.code, result.`callStatus`.error_buf)
    }
}
";
