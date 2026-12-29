#!/bin/bash
set -e

CLEAN=false
ENV=""
TAG=""

for arg in "$@"; do
  case "$arg" in
    --clean)
      CLEAN=true
      ;;
    *)
      if [ -z "$ENV" ]; then
        ENV="$arg"
      elif [ -z "$TAG" ]; then
        TAG="$arg"
      else
        echo "Error: Unexpected argument '$arg'"
        echo "Usage: $0 [--clean] [environment] [image_tag]"
        exit 1
      fi
      ;;
  esac
done

ENV=${ENV:-dev}
VALUES_FILE="k8s/values-$ENV.yaml"

if [ ! -f "$VALUES_FILE" ]; then
  echo "Error: Values file $VALUES_FILE does not exist."
  exit 1
fi

TAG=${TAG:-$(date +%Y%m%d-%H%M%S)}

if [ "$CLEAN" = true ]; then
  echo "Cleaning up existing deployment for environment: $ENV..."

  # Terminate port-forwarding
  echo "Stopping any running port-forward processes..."
  pgrep -f "port-forward svc/caatch-frontend" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-backend" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-kibana" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-elasticsearch" | xargs kill -9 2>/dev/null || true

  # Remove finalizers to prevent getting stuck in Terminating state (common in local Kind clusters)
  if command -v kubectl >/dev/null 2>&1; then
    echo "Patching services and PVCs to clear finalizers..."
    kubectl patch svc caatch-backend -p '{"metadata":{"finalizers":null}}' --type=merge 2>/dev/null || true
    kubectl patch svc caatch-frontend -p '{"metadata":{"finalizers":null}}' --type=merge 2>/dev/null || true
    kubectl patch pvc caatch-cockroach-pvc -p '{"metadata":{"finalizers":null}}' --type=merge 2>/dev/null || true
  fi

  # Uninstall helm chart
  if helm list -q | grep -q "^caatch$"; then
    echo "Uninstalling Helm release caatch..."
    helm uninstall caatch --wait
  else
    echo "No existing Helm release 'caatch' found."
  fi

  # Delete PVC
  if command -v kubectl >/dev/null 2>&1; then
    echo "Ensuring persistent volume claims are deleted..."
    kubectl delete pvc -l app.kubernetes.io/instance=caatch --ignore-not-found=true --wait=false

    echo "Waiting for pods to be fully terminated..."
    kubectl wait --for=delete pod -l app.kubernetes.io/instance=caatch --timeout=10s 2>/dev/null || true
  fi

  echo "Cleanup complete. Starting deployment from scratch..."
fi

echo "Using image tag: $TAG"

# Build backend
echo "Building backend image for environment: $ENV..."
docker build -t caatch-backend:$TAG ./backend

# Build frontend
echo "Building frontend image..."
docker build -t caatch-frontend:$TAG \
  --build-arg NEXT_PUBLIC_API_URL=http://localhost:8000 \
  --build-arg NEXT_PUBLIC_IMAGE_TAG=$TAG \
  ./frontend

# Build pipelines worker image (skipped in CI integration jobs unless CI_FULL_STACK=true,
# since pipelines are verified in their own dedicated CI job and Kind runners have ~7 GiB RAM).
BUILD_PIPELINES=true
if [ -n "${CI:-}" ] && [ "${CI_FULL_STACK:-false}" != "true" ]; then
  BUILD_PIPELINES=false
fi
if [ "$BUILD_PIPELINES" = true ]; then
  echo "Building pipelines image..."
  docker build -t caatch-pipelines:$TAG ./pipelines
fi

# Load images into Kind cluster (dev environment)
if [ "$ENV" = "dev" ] && command -v kind >/dev/null 2>&1; then
  echo "Loading new images into Kind cluster 'desktop'..."
  kind load docker-image caatch-backend:$TAG --name desktop
  kind load docker-image caatch-frontend:$TAG --name desktop
  if [ "$BUILD_PIPELINES" = true ]; then
    kind load docker-image caatch-pipelines:$TAG --name desktop
  fi
fi

# Deploy Helm chart (automatically include gitignored local secret overrides if present)
HELM_EXTRA_ARGS=()
LOCAL_VALUES_FILE="k8s/values-$ENV.local.yaml"
if [ -f "$LOCAL_VALUES_FILE" ]; then
  echo "Including local override values from $LOCAL_VALUES_FILE..."
  HELM_EXTRA_ARGS+=(-f "$LOCAL_VALUES_FILE")
fi
if [ -n "${CAATCH_JWT_SECRET:-}" ]; then
  HELM_EXTRA_ARGS+=(--set "backend.auth.jwtSecret=$CAATCH_JWT_SECRET")
fi
if [ -n "${BOOTSTRAP_ADMIN_EMAIL:-}" ]; then
  HELM_EXTRA_ARGS+=(--set "backend.auth.bootstrapAdminEmail=$BOOTSTRAP_ADMIN_EMAIL")
fi
if [ -n "${BOOTSTRAP_ADMIN_PASSWORD:-}" ]; then
  HELM_EXTRA_ARGS+=(--set "backend.auth.bootstrapAdminPassword=$BOOTSTRAP_ADMIN_PASSWORD")
fi
if [ -n "${CI:-}" ] && [ "${CI_FULL_STACK:-false}" != "true" ]; then
  echo "CI mode detected: disabling ELK, Ollama, and CronJob pipelines to fit cleanly in Kind runner RAM..."
  HELM_EXTRA_ARGS+=(
    --set "observability.enabled=false"
    --set "observability.elk.enabled=false"
    --set "ollama.enabled=false"
    --set "pipelines.enabled=false"
  )
fi

echo "Deploying Helm chart with values from $VALUES_FILE..."
helm upgrade --install caatch ./k8s \
  -f "$VALUES_FILE" \
  "${HELM_EXTRA_ARGS[@]}" \
  --set "backend.image.tag=$TAG" \
  --set "frontend.image.tag=$TAG" \
  --set "pipelines.image.tag=$TAG"

# Automatically expose ports and load local Parquet data in dev environment ONLY.
# In staging and prod, database seeding/loading must always be executed manually.
if [ "$ENV" = "dev" ] && [ -z "$CI" ]; then
  echo "Waiting for deployments to be fully ready before mapping ports..."
  kubectl rollout status deployment/caatch-backend --timeout=120s
  kubectl rollout status deployment/caatch-frontend --timeout=120s

  echo "Exposing services on local ports..."
  # Terminate any existing port-forwarding to prevent port conflicts
  pgrep -f "port-forward svc/caatch-frontend" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-backend" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-kibana" | xargs kill -9 2>/dev/null || true
  pgrep -f "port-forward svc/caatch-elasticsearch" | xargs kill -9 2>/dev/null || true

  # Start port forwarding in the background with nohup to survive shell session exit
  nohup kubectl port-forward svc/caatch-frontend 3000:3000 --address 0.0.0.0 >/dev/null 2>&1 &
  nohup kubectl port-forward svc/caatch-backend 8000:8000 --address 0.0.0.0 >/dev/null 2>&1 &
  if kubectl get svc caatch-kibana >/dev/null 2>&1; then
    nohup kubectl port-forward svc/caatch-kibana 5601:5601 --address 0.0.0.0 >/dev/null 2>&1 &
    nohup kubectl port-forward svc/caatch-elasticsearch 9200:9200 --address 0.0.0.0 >/dev/null 2>&1 &
  fi

  # Wait until backend finishes Alembic migrations and serves /api/health
  for _ in $(seq 1 30); do
    if curl -sf http://localhost:8000/api/health >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done

  if [ -f "data/snapshots/LATEST" ] && command -v poetry >/dev/null 2>&1; then
    SNAP_VER=$(tr -d '[:space:]' < data/snapshots/LATEST)
    echo "Restoring versioned disk snapshot ($SNAP_VER) into dev CockroachDB (dev-only)..."
    pgrep -f "port-forward svc/caatch-cockroach" | xargs kill -9 2>/dev/null || true
    kubectl port-forward svc/caatch-cockroach 26257:26257 >/dev/null 2>&1 &
    CRDB_PF_PID=$!

    for _ in $(seq 1 15); do
      if (echo >/dev/tcp/127.0.0.1/26257) 2>/dev/null; then
        break
      fi
      sleep 1
    done

    RESTORE_FLAGS=""
    if [ "$CLEAN" = true ]; then
      RESTORE_FLAGS="--clear"
    fi
    (cd pipelines && poetry run caatch-pipelines snapshot restore --version "$SNAP_VER" --database-url "cockroachdb+asyncpg://root@localhost:26257/caatch" $RESTORE_FLAGS)
    kill "$CRDB_PF_PID" 2>/dev/null || true
  elif [ -d "data/processed" ] && command -v poetry >/dev/null 2>&1; then
    echo "Loading local Parquet dataset into dev CockroachDB (dev-only)..."
    pgrep -f "port-forward svc/caatch-cockroach" | xargs kill -9 2>/dev/null || true
    kubectl port-forward svc/caatch-cockroach 26257:26257 >/dev/null 2>&1 &
    CRDB_PF_PID=$!

    for _ in $(seq 1 15); do
      if (echo >/dev/tcp/127.0.0.1/26257) 2>/dev/null; then
        break
      fi
      sleep 1
    done

    LOAD_FLAGS=""
    if [ "$CLEAN" = true ]; then
      LOAD_FLAGS="--full"
    fi
    (cd pipelines && poetry run caatch-pipelines load --database-url "cockroachdb+asyncpg://root@localhost:26257/caatch" $LOAD_FLAGS)
    (cd pipelines && poetry run caatch-pipelines stage sync_reference_data --database-url "cockroachdb+asyncpg://root@localhost:26257/caatch")
    kill "$CRDB_PF_PID" 2>/dev/null || true
  fi

  if kubectl get svc caatch-kibana >/dev/null 2>&1; then
    echo "Services mapped: Frontend at http://localhost:3000, Backend at http://localhost:8000, Kibana at http://localhost:5601 (Dashboard: http://localhost:5601/app/dashboards#/view/caatch-observability-$ENV)"
  else
    echo "Services mapped: Frontend at http://localhost:3000 and Backend at http://localhost:8000"
  fi
fi

echo "Deployment complete! Run 'kubectl get pods' and 'kubectl get svc' to see the status."
echo "Using image tag: $TAG"
