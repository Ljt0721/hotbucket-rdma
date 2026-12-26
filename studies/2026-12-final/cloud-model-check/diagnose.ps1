# Collect server logs and port/process state from the three memory nodes into diagnose.log (read-only).
$cfg = (Resolve-Path (Join-Path $PSScriptRoot '..\cloud-20261205-042456\ssh.conf')).Path
$log = Join-Path $PSScriptRoot 'diagnose.log'
"started $(Get-Date -Format o)" | Out-File $log -Encoding utf8
foreach ($n in 'fyp-a','fyp-b','fyp-c','fyp-coord') {
  "===== $n =====" | Out-File $log -Append -Encoding utf8
  ssh -F $cfg -o BatchMode=yes -o ConnectTimeout=10 $n 'hostname; uptime; ls -la /root/cloud-model-check-v1/ 2>&1 | head; for f in /root/cloud-model-check-v1/v4-52-none-0/*.log; do echo "--- $f"; tail -n 30 "$f"; done; echo "--- listening"; ss -ltnp 2>&1 | grep -E "178|hotbucket" ; echo "--- processes"; ps aux | grep -v grep | grep hotbucket; echo "--- rdma"; rdma link; rdma resource 2>&1 | head' 2>&1 | Out-File $log -Append -Encoding utf8
}
"finished $(Get-Date -Format o)" | Out-File $log -Append -Encoding utf8
"diagnose.log written"
