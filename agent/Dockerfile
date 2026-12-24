FROM public.ecr.aws/amazonlinux/amazonlinux:2023
WORKDIR /app
# V2 restores every session from one snapshot; this OpenSSL reseeds after restore.
RUN dnf swap -y openssl-libs openssl-snapsafe-libs \
 && dnf install -y python3.12 python3.12-pip && dnf clean all
COPY requirements.txt .
RUN python3.12 -m pip install --no-cache-dir -r requirements.txt
COPY *.py ./
ENV PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python3.12", "main.py"]
