# DairyIQ - Smart Dairy Farming Dashboard
    pip install -r requirements.txt
    python app.py            # http://127.0.0.1:5000
Env: HOST, PORT, GATEWAY_KEY (require X-API-Key), MQTT_HOST/MQTT_PORT (topic dairy/<COW_ID>/telemetry)
Model: Feed -> Health <- Temp, Health -> Milk. Edit CPTs live in the Bayesian Lab tab (or bayes.py).
