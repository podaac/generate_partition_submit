# Switch to ECR Public to avoid Docker Hub rate limits (or keep amazon/aws-lambda-python:3.12)
FROM public.ecr.aws/lambda/python:3.12

# Patch OS packages, install tcsh, remove local-only Go RIE binary, and clean dnf cache
RUN dnf update -y \
    && dnf install -y tcsh \
    && dnf clean all \
    && rm -rf /var/cache/dnf /usr/local/bin/aws-lambda-rie

# Install Python dependencies without leaving duplicate wheels in /root/.cache/pip
COPY requirements.txt .
RUN pip3 install --no-cache-dir --upgrade pip \
    && pip3 install --no-cache-dir -r requirements.txt --target "${LAMBDA_TASK_ROOT}"

# Copy Lambda handler code
COPY ./partition_submit/ "${LAMBDA_TASK_ROOT}/"

LABEL version="0.2" \
      description="Containerized Generate: Partition & Submit"

CMD [ "partition_and_submit.event_handler" ]