# OCI Ubuntu ARM64 deployment

This deploys the existing Python service as one process. SQLite stays on the VM boot volume, and the background dispatch worker stays in the same systemd service as the HTTP API. It does not use PostgreSQL or Redis.

## OCI instance setup

1. In OCI, create a VCN with a public subnet and an internet gateway. Add ingress rules for TCP 22 from **your own public IP**, and TCP 80 and 443 from the internet. Allow outbound traffic needed for package installation and Let's Encrypt.
2. Create a Compute instance with an Ubuntu **aarch64/ARM64** image. Choose VM.Standard.A1.Flex and select 2 OCPUs / 12 GB RAM if the shape is available. Confirm the console marks the selected shape Always Free eligible. Choose a 50 GB boot volume, assign a public IP, and add your SSH public key.
3. Add a DNS A record for your API hostname pointing to the VM public IP. Wait until DNS resolves before requesting TLS.
4. SSH into the VM:

   ```sh
   ssh -i ~/.ssh/oci_tomato ubuntu@<VM_PUBLIC_IP>
   ```

5. Clone the public repository and run the installer:

   ```sh
   sudo apt-get update
   sudo apt-get install -y git
   git clone --branch main https://github.com/Suchitra-Siddharthan/tomato-live-backend.git ~/tomato-live-backend
   cd ~/tomato-live-backend
   sudo bash deploy/oci/install.sh
   ```

The installer creates a locked-down `tomato-live` system user, installs Python, Nginx, Certbot, SQLite tools, and UFW, installs the systemd unit, generates a random JWT signing secret if no environment file exists, and starts the service. The SQLite database path is `/var/lib/tomato-live/tomato.sqlite3`; systemd's `StateDirectory` owns that directory for the service user. The OCI boot volume is persistent across VM reboots.

## Configure hostname and HTTPS

Replace `api.example.com` below with the DNS name you created:

```sh
sudo sed -i 's/server_name _;/server_name api.example.com;/' /etc/nginx/sites-available/tomato-live
sudo nginx -t
sudo systemctl reload nginx
sudo certbot --nginx -d api.example.com
sudo certbot renew --dry-run
```

Let's Encrypt needs inbound port 80 during validation and inbound port 443 for HTTPS. Keep both OCI ingress rules and the UFW Nginx Full rule enabled.

## Verify and operate

```sh
sudo systemctl status tomato-live --no-pager
sudo systemctl status nginx --no-pager
curl --fail https://api.example.com/health
curl --fail https://api.example.com/openapi.json
sudo journalctl -u tomato-live -f
```

The health endpoint is shallow and does not require a database query. Nginx disables response buffering and allows long reads so SSE tracking events stream through the proxy.

The installer creates `/etc/tomato-live/tomato-live.env` as root-owned mode 0600. It generates `JWT_SECRET` with OpenSSL and sets the challenge-required webhook secret `whsec_aiopen_r2_test`. Keep `ENABLE_EVAL_ACTORS=true` while the evaluator needs the actor hook; disable it by editing the environment file and restarting the service after the challenge. `CORS_ORIGIN` is blank by default. If a browser frontend is used, set it to that exact origin, for example `https://app.example.com`, then restart the service. Do not put secrets in Git.

To update after a new commit is pushed:

```sh
cd /opt/tomato-live
sudo bash deploy/oci/install.sh
sudo systemctl status tomato-live --no-pager
```

To make a consistent SQLite backup while the service is live:

```sh
sudo install -d -m 0700 /var/backups/tomato-live
sudo sqlite3 /var/lib/tomato-live/tomato.sqlite3 ".backup '/var/backups/tomato-live/tomato-live-$(date +%F-%H%M%S).sqlite3'"
```

## Free-tier and availability limits

OCI's published Always Free A1 allowance is up to 1,500 OCPU-hours and 9,000 GB-hours monthly, equivalent to 2 OCPUs and 12 GB RAM running all month. Free capacity can be unavailable in a region. Oracle also reserves the right to reclaim an Always Free VM if it meets the published idle thresholds over a seven-day period. This can be relevant for a quiet demo; no VM host can guarantee uninterrupted availability. The boot volume and database remain persistent if the VM reboots, but a stop, capacity issue, or account action can still interrupt the URL.

Ubuntu ARM64 uses the system Python and no third-party Python packages. `requirements.txt` is intentionally empty of runtime dependencies.
