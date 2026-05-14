
import sys, os, re, json, uuid, threading
from flask import Flask, render_template, request, Response
from flask_socketio import SocketIO, emit
from pymongo import MongoClient
from bson import json_util
import config
import predict_utils
import iso8601
import datetime
from kafka import KafkaProducer, KafkaConsumer

app = Flask(__name__)
app.config['SECRET_KEY'] = 'bigdata2026'
socketio = SocketIO(app, async_mode='threading', cors_allowed_origins="*")

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://localhost:27017/')

client = MongoClient(MONGO_URI)

producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER])
PREDICTION_TOPIC = 'flight-delay-ml-request'
RESPONSE_TOPIC = 'flight-delay-ml-response'

# Hilo que escucha Kafka y emite por WebSocket
def kafka_listener():
    consumer = KafkaConsumer(
        RESPONSE_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset='latest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    for message in consumer:
        prediction = message.value
        print("Prediccion recibida de Kafka:", prediction)
        # Desde un hilo secundario hace falta contexto + broadcast para que llegue al cliente.
        with app.app_context():
            socketio.emit(
                'prediction_result',
                prediction,
                namespace='/'
            )

# En vez de threading.Thread, usamos el gestor de hilos de SocketIO para compati
# bilidad con eventlet/gevent sin problemas de concurrencia.
socketio.start_background_task(kafka_listener)

# --- Rutas originales (sin cambios) ---

@app.route("/on_time_performance")
def on_time_performance():
  carrier = request.args.get('Carrier')
  flight_date = request.args.get('FlightDate')
  flight_num = request.args.get('FlightNum')
  flight = client.agile_data_science.on_time_performance.find_one({
    'Carrier': carrier, 'FlightDate': flight_date, 'FlightNum': flight_num
  })
  return render_template('flight.html', flight=flight)

@app.route("/flights/<origin>/<dest>/<flight_date>")
def list_flights(origin, dest, flight_date):
  flights = client.agile_data_science.on_time_performance.find(
    {'Origin': origin, 'Dest': dest, 'FlightDate': flight_date},
    sort=[('DepTime', 1), ('ArrTime', 1)]
  )
  flight_count = flights.count()
  return render_template('flights.html', flights=flights,
    flight_date=flight_date, flight_count=flight_count)

@app.route("/total_flights")
def total_flights():
  total_flights = client.agile_data_science.flights_by_month.find({},
    sort=[('Year', 1), ('Month', 1)])
  return render_template('total_flights.html', total_flights=total_flights)

@app.route("/total_flights.json")
def total_flights_json():
  total_flights = client.agile_data_science.flights_by_month.find({},
    sort=[('Year', 1), ('Month', 1)])
  return json_util.dumps(total_flights, ensure_ascii=False)

@app.route("/total_flights_chart")
def total_flights_chart():
  total_flights = client.agile_data_science.flights_by_month.find({},
    sort=[('Year', 1), ('Month', 1)])
  return render_template('total_flights_chart.html', total_flights=total_flights)

@app.route("/airplanes")
@app.route("/airplanes/")
def search_airplanes():
  return render_template('all_airplanes.html', search_config=[], args={},
    airplanes=[], airplane_count=0, nav_path='', nav_offsets={})

@app.route("/airplanes/chart/manufacturers.json")
def airplane_manufacturers_chart():
  mfr_chart = client.agile_data_science.airplane_manufacturer_totals.find_one()
  return json.dumps(mfr_chart)

@app.route("/airplane/<tail_number>")
@app.route("/airplane/flights/<tail_number>")
def flights_per_airplane(tail_number):
  flights = client.agile_data_science.flights_per_airplane.find_one({'TailNum': tail_number})
  return render_template('flights_per_airplane.html', flights=flights, tail_number=tail_number)

@app.route("/airline/<carrier_code>")
def airline(carrier_code):
  airline_summary = client.agile_data_science.airlines.find_one({'CarrierCode': carrier_code})
  airline_airplanes = client.agile_data_science.airplanes_per_carrier.find_one({'Carrier': carrier_code})
  return render_template('airlines.html', airline_summary=airline_summary,
    airline_airplanes=airline_airplanes, carrier_code=carrier_code)

@app.route("/")
@app.route("/airlines")
@app.route("/airlines/")
def airlines():
  airlines = client.agile_data_science.airplanes_per_carrier.find()
  return render_template('all_airlines.html', airlines=airlines)

@app.route("/flights/search")
@app.route("/flights/search/")
def search_flights():
  return render_template('search.html', flights=[], flight_date=None,
    flight_count=0, nav_path='', nav_offsets={},
    carrier=None, origin=None, dest=None, tail_number=None, flight_number=None)

@app.route("/delays")
def delays():
  return render_template('delays.html')

project_home = os.environ["PROJECT_HOME"]

@app.route("/flights/delays/predict/regress", methods=['POST'])
def regress_flight_delays():
  return json.dumps({"error": "not implemented"})

@app.route("/flights/delays/predict")
def flight_delays_page():
  form_config = [
    {'field': 'DepDelay', 'label': 'Departure Delay', 'value': 5},
    {'field': 'Carrier', 'value': 'AA'},
    {'field': 'FlightDate', 'label': 'Date', 'value': '2016-12-25'},
    {'field': 'Origin', 'value': 'ATL'},
    {'field': 'Dest', 'label': 'Destination', 'value': 'SFO'},
    {'field': 'FlightNum', 'label': 'Flight Number', 'value': 1519},
  ]
  return render_template('flight_delays_predict.html', form_config=form_config)

@app.route("/flights/delays/predict/classify", methods=['POST'])
def classify_flight_delays():
  return json.dumps({"error": "not implemented"})

@app.route("/flights/delays/predict_batch")
def flight_delays_batch_page():
  form_config = [
    {'field': 'DepDelay', 'label': 'Departure Delay', 'value': 5},
    {'field': 'Carrier', 'value': 'AA'},
    {'field': 'FlightDate', 'label': 'Date', 'value': '2016-12-25'},
    {'field': 'Origin', 'value': 'ATL'},
    {'field': 'Dest', 'label': 'Destination', 'value': 'SFO'},
    {'field': 'FlightNum', 'label': 'Flight Number', 'value': 1519},
  ]
  return render_template("flight_delays_predict_batch.html", form_config=form_config)

@app.route("/flights/delays/predict_batch/results/<iso_date>")
def flight_delays_batch_results_page(iso_date):
  today_dt = iso8601.parse_date(iso_date)
  rounded_today = today_dt.date()
  iso_today = rounded_today.isoformat()
  rounded_tomorrow_dt = rounded_today + datetime.timedelta(days=1)
  iso_tomorrow = rounded_tomorrow_dt.isoformat()
  predictions = client.agile_data_science.prediction_results.find({
    'Timestamp': {"$gte": iso_today, "$lte": iso_tomorrow}
  })
  return render_template("flight_delays_predict_batch_results.html",
    predictions=predictions, iso_date=iso_date)

@app.route("/flights/delays/predict/classify_realtime", methods=['POST'])
def classify_flight_delays_realtime():
  api_field_type_map = {
    "DepDelay": float, "Carrier": str, "FlightDate": str,
    "Dest": str, "FlightNum": str, "Origin": str
  }
  api_form_values = {}
  for api_field_name, api_field_type in api_field_type_map.items():
    api_form_values[api_field_name] = request.form.get(api_field_name, type=api_field_type)

  prediction_features = dict(api_form_values)
  prediction_features['Distance'] = predict_utils.get_flight_distance(
    api_form_values['Origin'], api_form_values['Dest'])
  date_features_dict = predict_utils.get_regression_date_args(api_form_values['FlightDate'])
  for k, v in date_features_dict.items():
    prediction_features[k] = v
  prediction_features['Timestamp'] = predict_utils.get_current_timestamp()

  unique_id = str(uuid.uuid4())
  prediction_features['UUID'] = unique_id

  message_bytes = json.dumps(prediction_features).encode()
  producer.send(PREDICTION_TOPIC, message_bytes)
  producer.flush()

  response = {"status": "OK", "id": unique_id}
  return json_util.dumps(response)

@app.route("/flights/delays/predict_kafka")
def flight_delays_page_kafka():
  form_config = [
    {'field': 'DepDelay', 'label': 'Departure Delay', 'value': 5},
    {'field': 'Carrier', 'value': 'AA'},
    {'field': 'FlightDate', 'label': 'Date', 'value': '2016-12-25'},
    {'field': 'Origin', 'value': 'ATL'},
    {'field': 'Dest', 'label': 'Destination', 'value': 'SFO'}
  ]
  return render_template('flight_delays_predict_kafka.html', form_config=form_config)

@app.route("/flights/delays/predict/classify_realtime/response/<unique_id>")
def classify_flight_delays_realtime_response(unique_id):
  unique_id = (unique_id or "").strip()
  # El conector Mongo de Spark a veces escribe la clave en minúsculas según versión/config.
  prediction = client.agile_data_science.prediction_logs.find_one(
    {"$or": [{"UUID": unique_id}, {"uuid": unique_id}]}
  )
  response = {"status": "WAIT", "id": unique_id}
  if prediction:
    response["status"] = "OK"
    response["prediction"] = prediction
  return Response(
    json_util.dumps(response),
    mimetype="application/json",
  )

@app.route('/shutdown')
def shutdown():
  return 'Server shutting down...'

if __name__ == "__main__":
     socketio.run(
        app,
        debug=True,
        host='0.0.0.0',
        port=5001,
        allow_unsafe_werkzeug=True
    )
