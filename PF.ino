#include <InfluxDbClient.h>
#include <InfluxDbCloud.h>
#include <WiFiClientSecure.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include "DHT.h"
#include "ThingSpeak.h"

#define ARDUINOJSON_USE_LONG_LONG 0
#define ARDUINOJSON_ENABLE_NAN 0
#include <ArduinoJson.h>

const char* root_ca = R"EOF(
-----BEGIN CERTIFICATE-----
MIIFazCCA1OgAwIBAgIRAIIQz7DSQONZRGPgu2OCiwAwDQYJKoZIhvcNAQELBQAw
TzELMAkGA1UEBhMCVVMxKTAnBgNVBAoTIEludGVybmV0IFNlY3VyaXR5IFJlc2Vh
cmNoIEdyb3VwMRUwEwYDVQQDEwxJU1JHIFJvb3QgWDEwHhcNMTUwNjA0MTEwNDM4
WhcNMzUwNjA0MTEwNDM4WjBPMQswCQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJu
ZXQgU2VjdXJpdHkgUmVzZWFyY2ggR3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBY
MTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAK3oJHP0FDfzm54rVygc
h77ct984kIxuPOZXoHj3dcKi/vVqbvYATyjb3miGbESTtrFj/RQSa78f0uoxmyF+
0TM8ukj13Xnfs7j/EvEhmkvBioZxaUpmZmyPfjxwv60pIgbz5MDmgK7iS4+3mX6U
A5/TR5d8mUgjU+g4rk8Kb4Mu0UlXjIB0ttov0DiNewNwIRt18jA8+o+u3dpjq+sW
T8KOEUt+zwvo/7V3LvSye0rgTBIlDHCNAymg4VMk7BPZ7hm/ELNKjD+Jo2FR3qyH
B5T0Y3HsLuJvW5iB4YlcNHlsdu87kGJ55tukmi8mxdAQ4Q7e2RCOFvu396j3x+UC
B5iPNgiV5+I3lg02dZ77DnKxHZu8A/lJBdiB3QW0KtZB6awBdpUKD9jf1b0SHzUv
KBds0pjBqAlkd25HN7rOrFleaJ1/ctaJxQZBKT5ZPt0m9STJEadao0xAH0ahmbWn
OlFuhjuefXKnEgV4We0+UXgVCwOPjdAvBbI+e0ocS3MFEvzG6uBQE3xDk3SzynTn
jh8BCNAw1FtxNrQHusEwMFxIt4I7mKZ9YIqioymCzLq9gwQbooMDQaHWBfEbwrbw
qHyGO0aoSCqI3Haadr8faqU9GY/rOPNk3sgrDQoo//fb4hVC1CLQJ13hef4Y53CI
rU7m2Ys6xt0nUW7/vGT1M0NPAgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNV
HRMBAf8EBTADAQH/MB0GA1UdDgQWBBR5tFnme7bl5AFzgAiIyBpY9umbbjANBgkq
hkiG9w0BAQsFAAOCAgEAVR9YqbyyqFDQDLHYGmkgJykIrGF1XIpu+ILlaS/V9lZL
ubhzEFnTIZd+50xx+7LSYK05qAvqFyFWhfFQDlnrzuBZ6brJFe+GnY+EgPbk6ZGQ
3BebYhtF8GaV0nxvwuo77x/Py9auJ/GpsMiu/X1+mvoiBOv/2X/qkSsisRcOj/KK
NFtY2PwByVS5uCbMiogziUwthDyC3+6WVwW6LLv3xLfHTjuCvjHIInNzktHCgKQ5
ORAzI4JMPJ+GslWYHb4phowim57iaztXOoJwTdwJx4nLCgdNbOhdjsnvzqvHu7Ur
TkXWStAmzOVyyghqpZXjFaH3pO3JLF+l+/+sKAIuvtd7u+Nxe5AW0wdeRlN8NwdC
jNPElpzVmbUq4JUagEiuTDkHzsxHpFKVK7q4+63SM1N95R1NbdWhscdCb+ZAJzVc
oyi3B43njTOQ5yOf+1CceWxG1bQVs5ZufpsMljq4Ui0/1lvh+wjChP4kqKOJ2qxq
4RgqsahDYVvTH9w7jXbyLeiNdd8XM2w9U/t7y0Ff/9yi0GE44Za4rF2LN9d11TPA
mRGunUHBcnWEvgJBQl9nJEiU0Zsnvgc/ubhPgXRR4Xq37Z0j4r7g1SgEEzwxA57d
emyPxgcYxn/eR44/KJ4EBs+lVDR3veyJm+kXQ99b21/+jh5Xos1AnX5iItreGCc=
-----END CERTIFICATE-----
)EOF";

#include <ESP_Mail_Client.h>

#define SMTP_HOST "smtp.gmail.com"
#define SMTP_PORT 465
#define AUTHOR_EMAIL "danielrody@gmail.com"
#define AUTHOR_PASS "kcmeglqekniriunx"
#define RECIPIENT_EMAIL "daniel.rody@jala.university"

SMTPSession smtp;
void smtpCallback(SMTP_Status status);

const char* mqtt_user = "IoTFinal";
const char* mqtt_pass = "Final123";
const char* mqtt_host = "ee21544f1a0d49e182e250782c6db6cf.s1.eu.hivemq.cloud";
const int   mqtt_port = 8883;

const char* channel = "home/hall/logs";

WiFiClient httpClientTS;
WiFiClientSecure pubSubSecureClient;
PubSubClient mqttClient(pubSubSecureClient);

const char* apiKey ="GVZPVHAC0TKI1PNF";
const int channelId = 3197849;
const char* WIFI_NAME = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";
const char* server = "api.thingspeak.com";

#define INFLUXDB_URL "https://us-east-1-1.aws.cloud2.influxdata.com"
#define INFLUXDB_TOKEN "SQUfeYDewF7G5AXaL7pMWW6j5dry5uvbMfrA7kW8N58uYKr10EqUm6Nf_Bh5ISzQac3gBWCWKNRHAkYZEsn-CA=="
#define INFLUXDB_ORG "74ebb8835d229171"
#define INFLUXDB_BUCKET "IoT"

#define TZ_INFO "UTC-3"

InfluxDBClient influxClient(INFLUXDB_URL, INFLUXDB_ORG, INFLUXDB_BUCKET, INFLUXDB_TOKEN, InfluxDbCloud2CACert);
Point sensor("wifi_status");

#define BUZZER_PIN 32
#define ledRed 13
#define ledGreen 14

#define DHTPIN 4
#define DHTTYPE DHT22 
DHT dht(DHTPIN, DHTTYPE);

void conectarWifi() {
  WiFi.begin(WIFI_NAME, WIFI_PASSWORD);
  while (WiFi.status() != WL_CONNECTED) {
    Serial.println("Conectando Wi-Fi...");
    delay(800);
  }
  Serial.println("WiFi OK!");
}

void conectarMQTT() {
  Serial.print("Conectando ao MQTT... ");

  while (!mqttClient.connected()) {
    if (mqttClient.connect("ESP32Client", mqtt_user, mqtt_pass)) {
      Serial.println("Conectado ao MQTT!");
    } else {
      Serial.print("Falha, código=");
      Serial.println(mqttClient.state());
      delay(1500);
    }
  }
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
  Serial.print("MQTT Msg [");
  Serial.print(topic);
  Serial.print("]: ");

  for (uint i = 0; i < length; i++)
    Serial.print((char)payload[i]);

  Serial.println();
}

void publicarPayload(float temp, float hum) {
  StaticJsonDocument<128> doc;
  doc["temperature"] = temp;
  doc["humidity"] = hum;

  String payload;
  serializeJson(doc, payload);

  mqttClient.publish(channel, payload.c_str());
  Serial.println("MQTT enviado: " + payload);
}

bool enviarThingSpeak(float temp, float hum) {
  ThingSpeak.setField(1, temp);
  ThingSpeak.setField(2, hum);

  int status = ThingSpeak.writeFields(channelId, apiKey);

  Serial.println(status == 200 ? "ThingSpeak OK" : "ThingSpeak falhou");
  return status == 200;
}

void enviarEmail(float temp, float hum, bool alerta) {
  Serial.println("\nPreparando envio de email...");

  Session_Config config;
  config.server.host_name = SMTP_HOST;
  config.server.port = SMTP_PORT;
  config.login.email = AUTHOR_EMAIL;
  config.login.password = AUTHOR_PASS;
  config.login.user_domain = "";

  config.time.ntp_server = F("pool.ntp.org,time.nist.gov");
  config.time.gmt_offset = 3;
  config.time.day_light_offset = 0;

  smtp.callback(smtpCallback);
  smtp.debug(1);

  SMTP_Message msg;
  msg.sender.name = F("ESP32 Monitor");
  msg.sender.email = AUTHOR_EMAIL;
  msg.subject = F("[ALERTA] Condições críticas detectadas");
  msg.addRecipient(F("Admin"), RECIPIENT_EMAIL);

  String body = "⚠ ALERTA CRÍTICO ⚠\n\n";
  body += "Temperatura: " + String(temp) + " °C\n";
  body += "Humidade: " + String(hum) + " %\n";
  body += "Status: " + String(alerta ? "Crítico" : "Normal") + "\n";
  body += "\nEnviado automaticamente pelo ESP32.";

  msg.text.content = body.c_str();

  if (!smtp.connect(&config)) {
    Serial.println("Erro ao conectar SMTP.");
    return;
  }

  if (!MailClient.sendMail(&smtp, &msg)) {
    Serial.println("Falha ao enviar e-mail!");
  } else {
    Serial.println("Email enviado com sucesso!");
  }
}

void setup() {
  Serial.begin(115200);
  dht.begin();

  conectarWifi();

  pubSubSecureClient.setCACert(root_ca);
  mqttClient.setServer(mqtt_host, mqtt_port);
  mqttClient.setCallback(mqttCallback);
  conectarMQTT();

  pinMode(ledRed, OUTPUT);
  pinMode(ledGreen, OUTPUT);
  pinMode(BUZZER_PIN, OUTPUT);

  ThingSpeak.begin(httpClientTS);

  timeSync(TZ_INFO, "pool.ntp.org", "time.nis.gov");

  if (influxClient.validateConnection()) {
    Serial.print("Connected to InfluxDB: ");
    Serial.println(influxClient.getServerUrl());
  } else {
    Serial.print("InfluxDB connection failed: ");
    Serial.println(influxClient.getLastErrorMessage());
  }
}

void loop() {
  if (!mqttClient.connected())
    conectarMQTT();

  mqttClient.loop();

  float hum = dht.readHumidity();
  float temp = dht.readTemperature();

  if (isnan(temp) || isnan(hum)) {
    Serial.println("Erro ao ler DHT22");
    delay(2000);
    return;
  }

  bool alerta = (temp > 37 && hum > 70);

  Serial.println("Temp: " + String(temp) + "°C");
  Serial.println("Humidade: " + String(hum) + "%");

  if (alerta) {
    digitalWrite(ledRed, HIGH);
    digitalWrite(ledGreen, LOW);
    tone(BUZZER_PIN, 2000);
  } else {
    digitalWrite(ledRed, LOW);
    digitalWrite(ledGreen, HIGH);
    noTone(BUZZER_PIN);
  }

  publicarPayload(temp, hum);
  enviarThingSpeak(temp, hum);

  Point env("environment");

  if (alerta) {
    enviarEmail(temp, hum, alerta);
  }

  env.addTag("device", "ESP32-A1");
  env.addTag("location", "home");

  env.addField("temperature", temp);
  env.addField("humidity", hum);
  env.addField("alert", alerta ? 1 : 0);
  env.addField("led_red", digitalRead(ledRed));
  env.addField("led_green", digitalRead(ledGreen));
  env.addField("buzzer", alerta ? 1 : 0);

  if (!influxClient.writePoint(env)) {
    Serial.print("Erro InfluxDB: ");
    Serial.println(influxClient.getLastErrorMessage());
  } else {
    Serial.println("InfluxDB: dados registrados!");
  }

  delay(15000);
}

void smtpCallback(SMTP_Status status) {
  Serial.println(status.info());
}