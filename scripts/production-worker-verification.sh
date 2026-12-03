#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
ACTION="${1:?verify or cleanup is required}"
DELIVERY_ID="${2:?delivery ID is required}"
EXPECTED="${3:?expected task count is required}"
BATCH_ID="${4:?batch ID is required}"
BATCH_NAME="${5:?batch name is required}"
GROUP="${6:?worker group is required}"
[[ "$ACTION" == verify || "$ACTION" == cleanup ]] || exit 2
[[ "$DELIVERY_ID" =~ ^[1-9][0-9]*$ && "$EXPECTED" =~ ^[1-9][0-9]*$ && "$BATCH_ID" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ "$BATCH_NAME" =~ ^[A-Za-z0-9_-]+$ && "$GROUP" =~ ^group[12]$ ]] || exit 2
set -a
source deploy/.env
set +a
# 旧批次的扩展回收授权不能由共享环境继承到本批次；始终保护其他批次的未交付引用。
export PROD_EVICT_VERIFIED_SOURCE_CACHE=false
# 验收留在实际执行机，读取该机真实 manifest；跨机仅协调事实和审计，不共享工作目录。
if [[ "$GROUP" == group1 ]]; then
  NETWORK="${COMPOSE_PROJECT_NAME}_default"
  VOLUME="${COMPOSE_PROJECT_NAME}_archive_data"
  VERIFY_DB='jdbc:postgresql://postgres:5432/archive_delivery?currentSchema=archive_delivery'
  # 本机已有 PG，走 Compose exec 的只读查询，避免无谓启动临时 PG 客户端。
  unset PROD_REMOTE_PG_HOST
else
  NETWORK=host
  VOLUME=deploy_archive_data
  VERIFY_DB="${ARCHIVE_DB_URL%%\?*}?currentSchema=archive_delivery"
  export PROD_REMOTE_PG_HOST
  PROD_REMOTE_PG_HOST="$(python3 -c 'import os,urllib.parse; print(urllib.parse.urlparse(os.environ["ARCHIVE_DB_URL"].removeprefix("jdbc:")).hostname)')"
fi
DIRECTORY="$ROOT/docs/evidence/$BATCH_NAME/full"
mkdir -p "$DIRECTORY"
LOG="$DIRECTORY/external-$DELIVERY_ID.log"
if [[ "$ACTION" == verify ]]; then
  build_started=$SECONDS
  docker build -t archive-delivery-maven:test -f deploy/Dockerfile.test deploy >/dev/null
  container_started=$SECONDS
  docker run --rm --network "$NETWORK" --tmpfs /tmp:rw,nosuid,nodev,exec,size=2g \
    -e ARCHIVE_VERIFICATION_PROFILE=production -e ARCHIVE_REAL_E2E=true \
    -e ARCHIVE_VERIFY_EXPECTED_TASKS="$EXPECTED" -e ARCHIVE_VERIFY_DELIVERY_ID="$DELIVERY_ID" \
    -e ARCHIVE_VERIFY_SOURCE_CONTENT="${ARCHIVE_VERIFY_SOURCE_CONTENT:-false}" \
    -e ARCHIVE_VERIFY_ALLOW_CLEANED_WORK=true -e ARCHIVE_DB_URL="$VERIFY_DB" \
    -e ARCHIVE_DB_USER -e ARCHIVE_DB_PASSWORD \
    -v "$ROOT":/workspace -v "$HOME/.m2":/root/.m2 -v "$VOLUME":/data:ro -w /workspace \
    archive-delivery-maven:test mvn -q -pl delivery-worker -am -Dsurefire.failIfNoSpecifiedTests=false \
    '-Dtest=RealExternalVerificationTest#verifyRealDelivery' test > "$LOG" 2>&1
  # 独立测试内另记真实 GET，容器耗时包含 Maven 和进程启动。计时同验收日志一起封存。
  printf 'REAL VERIFY RUNTIME imageBuildSeconds=%s containerSeconds=%s\n' \
    "$((container_started-build_started))" "$((SECONDS-container_started))" >> "$LOG"
  # 跳过、缺少真实通过标记或失败均不能产生收据，后续回收必须核对这份日志 SHA。
  python3 - "$DELIVERY_ID" "$EXPECTED" "$LOG" <<'PY'
import datetime, hashlib, json, pathlib, re, sys
delivery, expected = map(int, sys.argv[1:3])
log = pathlib.Path(sys.argv[3])
if not re.search(rf'REAL E2E PASSED deliveryId={delivery} tasks={expected}\b', log.read_text()):
    raise RuntimeError('Independent external verification did not pass')
receipt = {'deliveryId': delivery, 'expected': expected, 'logSha256': hashlib.sha256(log.read_bytes()).hexdigest(),
           'verifiedAt': datetime.datetime.now(datetime.timezone.utc).isoformat()}
log.with_name(f'verified-{delivery}.json').write_text(json.dumps(receipt, indent=2)+'\n')
print(json.dumps(receipt))
PY
else
  # 复用同一白名单回收策略，中心 PG 只读二次复查，保留来源事实、最终 OSS/FTP 和 manifest。
  python3 - "$DELIVERY_ID" "$BATCH_ID" "$DIRECTORY" "$VOLUME" <<'PY'
import importlib.util, pathlib, shutil, subprocess, sys
spec = importlib.util.spec_from_file_location('remaining', 'scripts/production-remaining.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
mount = subprocess.check_output(['docker','volume','inspect','--format','{{.Mountpoint}}',sys.argv[4]],text=True).strip()
volume = pathlib.Path(mount)
runner.cleanup(int(sys.argv[1]), int(sys.argv[2]), pathlib.Path(sys.argv[3]), volume,
               include_sources=shutil.disk_usage(volume).free < 75 * 1024**3)
PY
fi
