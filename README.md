
# Network Monitoring

An application that will monitor TCP network call across VMs and visualize them in the form of a graph

## Prerequisite

- libbpf-tools (Install using `sudo apt install -y libbpf-tools`)
- kafka (Or run `docker compose up --build`)

## Run Agent

```bash
cd agent

python3 -m venv venv

pip install -r requirements.txt

source venv/bin/activate

sudo bash -c 'source venv/bin/activate && stdbuf -oL tcptracer-libbpf | python3 main.py'
```

## Authors

- [@Ankit Paul](https://github.com/Ankit-AP-Paul)
