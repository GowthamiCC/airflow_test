kubectl exec -i airflow-api-server-xx -- python - <<'EOF'
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.dag import DagModel
from airflow.utils.session import create_session
paused = []
with create_session() as s:
    for sd in s.query(SerializedDagModel).all():
        if "CustomCalendarTimetable" in str(sd.data):
            dm = s.get(DagModel, sd.dag_id)
            if dm is not None and not dm.is_paused:
                dm.is_paused = True
                paused.append(sd.dag_id)
print("Paused", len(set(paused)), "DAG(s):")
for d in sorted(set(paused)):
    print("  ", d)
EOF
