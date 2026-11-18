#!/usr/bin/env python
# -*- coding: utf-8 -*-
import asyncio
import json
import logging
import os
import time
from datetime import datetime

import aiohttp
from kafka import KafkaProducer
from kafka.errors import TopicAuthorizationFailedError, NoBrokersAvailable, SaslAuthenticationFailedError, KafkaTimeoutError

logging.basicConfig()
LOGGER = logging.getLogger()
LOGGER.setLevel(logging.INFO)

# identifiers (UniMaaS naming conventions): idShort of the aircraft (aircraftID aircraft_1 of the fleet VO)
ID_SHORT = "aircraft_1"
PRODUCT_ID = f"urn:ngsi-ld:Product:{ID_SHORT}"  # entity id sent to Kafka and the DPP NGSI-LD bridge
DATE_FORMAT = "%Y-%m-%d"

# the Thing Description holds the initial value ("default") of every property:
# /td.json inside the container, td_aircraft_1.json next to this script otherwise
TD_PATH = os.getenv("TD_PATH", "/td.json")
if not os.path.exists(TD_PATH):
    TD_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "td_aircraft_1.json")

# initialize properties with the default values of the TD: the VO runtime only
# applies <property>_init values, it does not apply the TD defaults by itself
with open(TD_PATH) as td_file:
    for name, schema in json.load(td_file)["properties"].items():
        globals()[name + "_init"] = schema.get("default")

VALID_STATUSES = {"in-use", "maintenance", "retired"}

bridge_healthy = False

# Base URL for bridge communication
BASE_URL = os.getenv("DPP_BRIDGE_URL", "https://unimaas.odins.es/dpp/vo-wot-ngsi-ld")

# publish to Kafka topic using SASL_PLAINTEXT security protocols.
# Prefix "aegean-product-" matches the PREFIXED ACL granted to User:publisher.
KAFKA_TOPIC = f"aegean-product-{ID_SHORT}-updates"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
KAFKA_USERNAME = os.getenv("KAFKA_PUBLISHER_USERNAME", "publisher")
KAFKA_PASSWORD = os.getenv("KAFKA_PUBLISHER_PASSWORD")

if not KAFKA_PASSWORD:
    raise RuntimeError("Missing environment variable: KAFKA_PUBLISHER_PASSWORD")


def _init_producer():
    try:
        p = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            security_protocol='SASL_PLAINTEXT',
            sasl_mechanism='SCRAM-SHA-512',
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
            api_version=(2, 6),
            max_block_ms=5000,
        )
        logging.getLogger('kafka').setLevel(logging.CRITICAL)
        # Metadata request: with auto.create.topics.enable=true and the
        # publisher's CREATE cluster ACL, this creates the VO topic on deploy.
        p.partitions_for(KAFKA_TOPIC)
        return p
    except KafkaTimeoutError:
        LOGGER.error("Kafka authentication failed for user '%s'.", KAFKA_USERNAME)
    except NoBrokersAvailable:
        LOGGER.error("Kafka broker not reachable at '%s'.", KAFKA_BOOTSTRAP)
    except SaslAuthenticationFailedError:
        LOGGER.error("Kafka authentication failed for user '%s'.", KAFKA_USERNAME)
    except Exception as e:
        LOGGER.error("Failed to initialize Kafka producer: %s", e)
    finally:
        logging.getLogger('kafka').setLevel(logging.WARNING)
    return None

producer = _init_producer()


def on_send_error(excp):
    if isinstance(excp, TopicAuthorizationFailedError):
        LOGGER.error("Authorization failed: user '%s' cannot produce to topic '%s'.", KAFKA_USERNAME, KAFKA_TOPIC)
    elif isinstance(excp, (SaslAuthenticationFailedError, KafkaTimeoutError)):
        LOGGER.error("Authentication failed for user '%s'.", KAFKA_USERNAME)
    else:
        LOGGER.error("Failed to send message to Kafka: %s", excp)


# Helper: update some lifecycle fields and emit the matching events
async def update_lifecycle(**fields):
    current = await exposed_thing.read_property("lifecycle")
    changed = {k: v for k, v in fields.items() if current.get(k) != v}
    if changed:
        current.update(changed)
        await exposed_thing.write_property("lifecycle", current)
    return changed


# Action handlers
async def getProductInfo_handler(params):
    return {name: await exposed_thing.read_property(name) for name in (
        "product_model", "registered_values", "lifecycle", "aircraft_attributes",
        "digital_documentation", "compliance_safety", "operators_facilities")}

async def updateLocation_handler(params):
    new_location = (params["input"] or {}).get("newLocation")
    if not new_location:
        return {"result": False, "message": "Missing newLocation in input"}
    await update_lifecycle(currentLocation=new_location)
    exposed_thing.emit_event("locationUpdated", new_location)
    return {"result": True, "message": f"Location updated to {new_location}"}

async def updateStatus_handler(params):
    new_status = (params["input"] or {}).get("status")
    if new_status not in VALID_STATUSES:
        return {"result": False, "message": f"Invalid status '{new_status}'. Allowed values are: {sorted(VALID_STATUSES)}"}
    await update_lifecycle(status=new_status)
    exposed_thing.emit_event("statusUpdated", new_status)
    return {"result": True, "message": f"Status updated to {new_status}"}

async def updateCondition_handler(params):
    new_condition = (params["input"] or {}).get("condition")
    if not new_condition:
        return {"result": False, "message": "Missing condition in input"}
    await update_lifecycle(condition=new_condition)
    exposed_thing.emit_event("conditionUpdated", new_condition)
    return {"result": True, "message": f"Condition updated to {new_condition}"}

async def updateNumberOfUses_handler(params):
    number_of_uses = (params["input"] or {}).get("numberOfUses")
    if not isinstance(number_of_uses, int) or isinstance(number_of_uses, bool) or number_of_uses < 0:
        return {"result": False, "message": "numberOfUses must be a non-negative integer"}
    await update_lifecycle(numberOfUses=number_of_uses)
    exposed_thing.emit_event("numberOfUsesUpdated", number_of_uses)
    return {"result": True, "message": f"Number of uses updated to {number_of_uses}"}

async def performMaintenance_handler(params):
    data = params["input"] or {}
    task_id = data.get("taskID")
    if not task_id:
        return {"result": False, "message": "Missing taskID in input"}
    date = data.get("date") or datetime.now().strftime(DATE_FORMAT)
    try:
        datetime.strptime(date, DATE_FORMAT)
    except (TypeError, ValueError):
        return {"result": False, "message": f"Invalid date '{date}', expected YYYY-MM-DD"}
    await update_lifecycle(lastMaintenanceDate=date)
    exposed_thing.emit_event("maintenancePerformed", {"taskID": task_id, "date": date})
    LOGGER.info("Maintenance %s recorded on %s", task_id, date)
    return {"result": True, "message": f"Maintenance {task_id} recorded on {date}"}


# Helper functions for bridge communication

# check bridge health periodically
async def check_bridge_health():
    global bridge_healthy
    try:
        async with aiohttp.request("GET", BASE_URL + "/health") as response:
            if response.status == 200:
                health = await response.json()
                LOGGER.info("Bridge health: %s", health)
                bridge_healthy = health.get("status") == "ok"
            else:
                LOGGER.error("Bridge health check failed with status: %d", response.status)
                bridge_healthy = False
    except aiohttp.ClientError as e:
        LOGGER.error("Bridge health check error: %s", e)
        bridge_healthy = False

# actual function to send property updates to the bridge
async def send_request_to_bridge(property_name, value):
    if not bridge_healthy:
        LOGGER.warning("Bridge not healthy; skipping update of property: %s", property_name)
        return None
    headers = {
        "Content-Type": "application/json",
        "accept": "application/json"
    }
    payload = {
        "product_id": PRODUCT_ID,
        "property": property_name,
        "data": value,
        "timestamp": time.time()
    }
    try:
        async with aiohttp.request("POST", BASE_URL + "/update/property", json=payload, headers=headers) as response:
            LOGGER.info("Bridge [%d]: %s", response.status, await response.text())
            return response.status
    except aiohttp.ClientError as e:
        LOGGER.error("Bridge update failed: %s", e)
        return None

async def publish_to_topic(property_name, property_value):
    if producer is None:
        LOGGER.error("Kafka producer not available; skipping publish to '%s'", KAFKA_TOPIC)
        return
    future = producer.send(KAFKA_TOPIC, {
        "product_id": PRODUCT_ID,
        "property": property_name,
        "data": property_value,
        "timestamp": time.time()
    })
    future.add_errback(on_send_error)


# Property change handlers: every change is published to Kafka and propagated to the DPP bridge
async def publish_full_property(property_name):
    value = await exposed_thing.read_property(property_name)
    asyncio.create_task(publish_to_topic(property_name, value))
    asyncio.create_task(send_request_to_bridge(property_name, value))

def lifecycle_on_next(data):
    asyncio.create_task(publish_full_property("lifecycle"))

def registered_values_on_next(data):
    asyncio.create_task(publish_full_property("registered_values"))

def aircraft_attributes_on_next(data):
    asyncio.create_task(publish_full_property("aircraft_attributes"))

def digital_documentation_on_next(data):
    asyncio.create_task(publish_full_property("digital_documentation"))

def compliance_safety_on_next(data):
    asyncio.create_task(publish_full_property("compliance_safety"))

def operators_facilities_on_next(data):
    asyncio.create_task(publish_full_property("operators_facilities"))
