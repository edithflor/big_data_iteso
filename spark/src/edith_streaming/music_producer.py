import argparse
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

SONGS = [
    ("Luz de Neon", "Luna Vega", "Pop", 205),
    ("Corazon Digital", "Luna Vega", "Pop", 192),
    ("Static Lines", "Neon Bridge", "Rock", 241),
    ("Night Drive", "Neon Bridge", "Rock", 228),
    ("Pixel Heart", "Kaida", "J-Pop", 199),
    ("Sakura Code", "Kaida", "J-Pop", 213),
    ("Orbit", "Solar Drift", "Electronic", 312),
    ("Deep Signal", "Solar Drift", "Electronic", 287),
    ("Raices", "Marisol Cantu", "Regional", 176),
    ("Tierra Mia", "Marisol Cantu", "Regional", 188),
]

ACTIONS = ["play", "skip", "like"]
ACTION_WEIGHTS = [70, 20, 10] 
DEVICES = ["mobile", "desktop", "smart_speaker"]

NUM_USERS = 20
DELAY_MIN = 1 
DELAY_MAX = 3  

def get_plan(user_id):
    # every user always has the same plan (users 3, 6, 9... are premium)
    number = int(user_id.split("_")[1])
    if number % 3 == 0:
        return "Premium"
    return "Free"

def generate_event():
    song, artist, genre, song_duration = random.choice(SONGS)
    user_id = f"user_{random.randint(1, NUM_USERS)}"
    action = random.choices(ACTIONS, weights=ACTION_WEIGHTS)[0]

    # seconds played depends on the action
    if action == "play":
        seconds_played = random.randint(30, song_duration)
    elif action == "skip":
        seconds_played = random.randint(1, 29)
    else:
        seconds_played = 0

    event = {
        "event_id": f"{user_id}-{int(time.time() * 1000)}",
        "user_id": user_id,
        "plan": get_plan(user_id),
        "song": song,
        "artist": artist,
        "genre": genre,
        "action": action,
        "seconds_played": seconds_played,
        "device": random.choice(DEVICES),
        "event_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    return event

def run_producer(args):
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda event: json.dumps(event).encode("utf-8"),
    )

    print(f"Connected to broker : {args.broker}")
    print(f"Topic               : {args.topic}")
    print(f"Records to send     : {'unlimited' if args.records == 0 else args.records}")
    print(f"Delay between records: {DELAY_MIN}-{DELAY_MAX} seconds")
    print("-" * 55)
    count = 0
    
    try:
        while args.records == 0 or count < args.records:
            event = generate_event()
            producer.send(args.topic, key=event["user_id"], value=event)
            producer.flush()
            count += 1
            print(f"[{count}] Sent: {event}")
            if args.records != 0 and count >= args.records:
                break
            time.sleep(random.randint(DELAY_MIN, DELAY_MAX))
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.close()
        print(f"\nTotal records sent: {count}")

def build_parser():
    parser = argparse.ArgumentParser(description="Send random music streaming events to a Kafka topic.")
    parser.add_argument("--broker", default="kafka:9093", help="Kafka broker address")
    parser.add_argument("--topic", default="music-events", help="Kafka topic name")
    parser.add_argument("--records", type=int, default=0, help="Number of records (0 = unlimited)")
    return parser


def main():
    args = build_parser().parse_args()
    run_producer(args)


if __name__ == "__main__":
    main()