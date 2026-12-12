#[cfg(target_os = "linux")]
#[test]
fn watchdog_terminates_detached_descendant() {
    use std::process::Command;
    let script = r#"
import os, signal, subprocess, sys, time
server = subprocess.Popen([sys.executable, '-u', '-c', 'import subprocess,time; p=subprocess.Popen(["sleep","60"], start_new_session=True); print(p.pid, flush=True); time.sleep(60)'], stdout=subprocess.PIPE, text=True, start_new_session=True)
grandchild = int(server.stdout.readline())
r, w = os.pipe()
watchdog = subprocess.Popen([sys.argv[1], str(server.pid), '100', str(r)], pass_fds=(r,))
os.close(r)
os.close(w)
try:
    watchdog.wait(timeout=3)
    server.wait(timeout=3)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        try:
            with open(f'/proc/{grandchild}/stat') as f: state = f.read().split(') ')[1][0]
        except FileNotFoundError:
            break
        if state == 'Z': break
        time.sleep(.02)
    else:
        raise AssertionError('detached descendant survived watchdog')
finally:
    try: os.kill(grandchild, signal.SIGKILL)
    except ProcessLookupError: pass
    if server.poll() is None: server.kill()
"#;
    let status = Command::new("python3")
        .args(["-c", script, env!("CARGO_BIN_EXE_mcp-reaper-watchdog")])
        .status()
        .expect("run watchdog scenario");
    assert!(status.success());
}
