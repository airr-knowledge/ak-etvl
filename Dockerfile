# set base image (host OS)
FROM python:3.9.23

# Install jq so we can process JSON
RUN export DEBIAN_FRONTEND=noninteractive && apt-get update && apt-get install -y --fix-missing \
    jq \
    nano \
    less \
    rsync

# https://stackoverflow.com/questions/53835198/integrating-python-poetry-with-docker
ENV YOUR_ENV=${YOUR_ENV} \
  PYTHONFAULTHANDLER=1 \
  PYTHONUNBUFFERED=1 \
  PYTHONHASHSEED=random \
  PIP_NO_CACHE_DIR=off \
  PIP_DISABLE_PIP_VERSION_CHECK=on \
  PIP_DEFAULT_TIMEOUT=100 \
  POETRY_VIRTUALENVS_CREATE=false \
  POETRY_VERSION=1.1.13

# flag for being in docker
ENV AKC_DOCKER=1

# System deps:
RUN pip install "poetry==$POETRY_VERSION"

# set the working directory in the container
WORKDIR /work

#RUN pip install schema-automator
#RUN pip install appengine-python-standard
#RUN pip install cruft

# AIRR requirements
RUN pip install biopython
RUN pip install "airr==1.6.1"

RUN mkdir /ak-etvl
COPY . /ak-etvl

RUN cd /ak-etvl/ak-schema && make install
