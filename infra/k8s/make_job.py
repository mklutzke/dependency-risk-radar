"""
Print a Kubernetes Job manifest (JSON, which kubectl accepts) for one pipeline run.
Built in Python so globs and quotes in arguments survive intact.

  python3 infra/k8s/make_job.py land  <name> -- <args for pipeline/01>
  python3 infra/k8s/make_job.py spark <name> -- <args for pipeline/02>

Reads IMAGE, NAMESPACE, PROJECT_ID and the Spark sizing variables from the
environment (set by infra/env.sh and infra/05_spark_job.sh).
"""
import json
import os
import sys

kind, name = sys.argv[1], sys.argv[2]
args = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
env = os.environ
image, ns = env["IMAGE"], env.get("NAMESPACE", "drr")

if kind == "land":
    command = ["python3", "/opt/drr/pipeline/01_land_gharchive.py", *args]
    resources = {"requests": {"cpu": env.get("LAND_CPU", "1"), "memory": "2Gi"},
                 "limits": {"memory": "4Gi"}}
elif kind == "spark":
    if "--run-id" not in args:
        args += ["--run-id", name]
    conf = {
        "spark.kubernetes.namespace": ns,
        "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
        "spark.kubernetes.container.image": image,
        "spark.kubernetes.container.image.pullPolicy": "Always",
        "spark.kubernetes.driver.pod.name": f"{name}-driver",
        "spark.kubernetes.executor.podNamePrefix": name,
        "spark.kubernetes.submission.waitAppCompletion": "true",
        "spark.executor.instances": env.get("EXECUTORS", "5"),
        "spark.executor.cores": env.get("EXEC_CORES", "3"),
        "spark.kubernetes.executor.request.cores": env.get("EXEC_REQ_CORES", "2.8"),
        "spark.executor.memory": env.get("EXEC_MEM", "7g"),
        "spark.executor.memoryOverhead": env.get("EXEC_OVERHEAD", "1g"),
        "spark.driver.memory": env.get("DRIVER_MEM", "2g"),
        "spark.kubernetes.driver.request.cores": env.get("DRIVER_REQ_CORES", "0.5"),
        "spark.hadoop.fs.gs.project.id": env["PROJECT_ID"],
    }
    command = ["/opt/spark/bin/spark-submit",
               "--master", "k8s://https://kubernetes.default.svc:443",
               "--deploy-mode", "cluster", "--name", name]
    for k, v in conf.items():
        command += ["--conf", f"{k}={v}"]
    command += [f"local:///opt/drr/pipeline/{env.get('SPARK_SCRIPT', '02_silver_events.py')}", *args]
    resources = {"requests": {"cpu": "100m", "memory": "512Mi"}, "limits": {"memory": "1Gi"}}
else:
    sys.exit(f"unknown kind {kind!r}")

job = {
    "apiVersion": "batch/v1",
    "kind": "Job",
    "metadata": {"name": name, "namespace": ns, "labels": {"app": "drr", "drr/kind": kind}},
    "spec": {
        "backoffLimit": 0,
        "ttlSecondsAfterFinished": 86400,
        "template": {
            "metadata": {"labels": {"app": "drr", "drr/kind": kind, "drr/run": name}},
            "spec": {
                "serviceAccountName": "spark",
                "restartPolicy": "Never",
                "containers": [{"name": kind, "image": image, "imagePullPolicy": "Always",
                                "command": command, "resources": resources}],
            },
        },
    },
}
print(json.dumps(job, indent=2))
