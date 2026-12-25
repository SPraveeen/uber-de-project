
import json
import os
import logging

from dotenv import load_dotenv
from azure.eventhub import EventHubProducerClient, EventData

from data import generate_uber_ride_confirmation

load_dotenv()

CONNECTION_STRING = os.getenv("CONNECTION_STRING")
EVENT_HUBNAME = os.getenv("EVENT_HUBNAME")

logging.basicConfig(level=logging.INFO)


def send_to_event_hub(ride_data):

    if not CONNECTION_STRING:
        raise ValueError("CONNECTION_STRING is missing")

    if not EVENT_HUBNAME:
        raise ValueError("EVENT_HUBNAME is missing")

    try:
        print(f"Connecting to Event Hub: {EVENT_HUBNAME}")

        # Create producer
        with EventHubProducerClient.from_connection_string(
            conn_str=CONNECTION_STRING,
            eventhub_name=EVENT_HUBNAME
        ) as producer:

            # Convert ride data into JSON
            ride_json = json.dumps(ride_data)

            # Create event batch
            event_batch = producer.create_batch()

            # Add event
            event_batch.add(EventData(ride_json))

            # Send event
            producer.send_batch(event_batch)

            print("SUCCESS: Event sent to Azure Event Hub!")
            print(f"Event payload: {ride_json}")

            return True

    except Exception as e:
        logging.exception("Event Hub publishing failed")
        return False


if __name__ == "__main__":

    print("=" * 60)
    print("UBER RIDE EVENT GENERATOR")
    print("=" * 60)

    ride = generate_uber_ride_confirmation()

    print(json.dumps(ride, indent=2))

    print("\nSending event to Azure Event Hub...")

    result = send_to_event_hub(ride)

    print("\nFinal Status:", result)
