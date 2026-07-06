import os
from twilio.rest import Client

# Hardcode your credentials for this demo to save time
account_sid = "TWILIO_ACCOUNT_SID"
auth_token = "TWILIO_AUTH_TOKEN" 
client = Client(account_sid, auth_token)

call = client.calls.create(
    url="https://coessential-unstanzaic-leda.ngrok-free.dev/twilio/voice",
    to="+918428923570",  # REPLACE WITH YOUR BOSS'S NUMBER
    from_="+17655084264" # YOUR TWILIO NUMBER
)

print(f"Call started! ID: {call.sid}")