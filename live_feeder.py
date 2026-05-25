import psycopg2
import random
import time
import uuid
from datetime import datetime

conn = psycopg2.connect(
    host='localhost', port=5432,
    user='rideguard', password='rideguard123',
    dbname='rideguard_db'
)
cur = conn.cursor()

zones = ['Koregaon_Park','Hinjewadi','Shivajinagar','Hadapsar','Kothrud']
print('✅ Live feeder started! Watch dashboard update every 10s')

while True:
    zone = random.choice(zones)
    
    # Insert 15 clean rides
    for _ in range(15):
        cur.execute(
            "INSERT INTO bronze.ride_events(event_id,timestamp,device_id,user_id,latitude,longitude,pickup_zone,is_bot,event_type,ingested_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (str(uuid.uuid4()), datetime.utcnow().isoformat(), str(uuid.uuid4()), str(uuid.uuid4()),
             18.52+random.uniform(-0.01,0.01), 73.86+random.uniform(-0.01,0.01),
             random.choice(zones), False, 'ride_request', datetime.utcnow())
        )
    
    # Insert 5 bot requests
    for _ in range(5):
        cur.execute(
            "INSERT INTO bronze.dead_letter_queue(event_id,timestamp,device_id,user_id,latitude,longitude,pickup_zone,is_bot,event_type,flagged_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (str(uuid.uuid4()), datetime.utcnow().isoformat(), 'bot-'+str(random.randint(1,10)), str(uuid.uuid4()),
             18.52+random.uniform(-0.001,0.001), 73.86+random.uniform(-0.001,0.001),
             random.choice(zones), True, 'ride_request', datetime.utcnow())
        )
    
    # Update surge zones
    cur.execute("""
        INSERT INTO silver.surge_zones(pickup_zone,real_demand,surge_multiplier,snapshot_at)
        SELECT pickup_zone, COUNT(*) as real_demand,
               LEAST(COUNT(*)/500.0, 4.0) as surge_multiplier, NOW()
        FROM bronze.ride_events
        GROUP BY pickup_zone
    """)
    
    conn.commit()
    print(f'✅ Inserted 20 events at {datetime.utcnow().strftime("%H:%M:%S")} | Zone: {zone}')
    time.sleep(10)