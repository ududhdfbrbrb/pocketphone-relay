# PocketPhone Relay

Lets PocketPhone calls, video calls, voice, messages and contacts work on **any** Minecraft server
(DonutSMP, Hypixel, anything) as long as both people have the PocketPhone mod.
On servers that have PocketPhone installed the phone talks to the server directly and doesn't need this.

Players log in with the same Mojang check Minecraft servers use, so only real accounts can join and
nobody can pretend to be someone else. Everyone you call has to use the same relay address.

## Run it on your PC
1. Install Node.js 18 or newer.
2. In this folder: `npm install` then `npm start`
3. Forward TCP port **8787** on your router to your PC.
4. In the phone: Settings > Voice > relay address: `ws://YOUR-PUBLIC-IP:8787` (press Enter).

## Run it for free online (no port forwarding)
Render.com: New > Web Service > upload this folder (or a GitHub repo of it),
Build command `npm install`, Start command `npm start`. Render gives you an address like
`https://pocketphone-relay.onrender.com` - put it in the phone as `wss://pocketphone-relay.onrender.com`.
(Free Render services fall asleep after a while; the first connect can take ~30s.)

## Settings (environment variables)
- `PORT` - port to listen on (default 8787)
- `DATA_FILE` - where contacts/messages/call history are saved (default `pocketphone-data.json` here)
- `ALLOW_OFFLINE=1` - skip the Mojang account check (testing only)
