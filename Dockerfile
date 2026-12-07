# ---- native extension (Rust): built here, shipped as a wheel; no Rust toolchain in the final image ----
FROM python:3.11-slim AS native-build

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates build-essential \
    && rm -rf /var/lib/apt/lists/*
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.100.1
ENV PATH=/root/.cargo/bin:$PATH
RUN pip install --no-cache-dir "maturin>=1.5,<2"

# Only native/ is copied, so a change to the Python code never rebuilds the extension.
COPY native/ /native/
RUN cd /native && maturin build --release --locked -o /wheels

# ---- runtime ----
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    default-libmysqlclient-dev \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# The Rust hot paths (pipeline/native.py). The import check fails the build instead of a worker running without them.
COPY --from=native-build /wheels/ /tmp/wheels/
RUN pip install --no-cache-dir /tmp/wheels/*.whl && rm -rf /tmp/wheels \
    && python -c "import intent_native; print('intent_native', intent_native.__version__)"

# Copy project files
COPY . .

# Run the intent data aggregation pipeline
CMD ["python", "aws_background.py"]
