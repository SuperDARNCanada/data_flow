#!/bin/bash
# Copyright 2022 SuperDARN Canada, University of Saskatchewan
# Author: Theodore Kolkman
#
# Configuration file for data flow repository

source "${HOME}/.profile"   # Get $SDC_SERV_IP for telemetry uses

###################################################################################################

# Valid site RADAR_ID values
readonly VALID_IDS=("sas" "pgr" "inv" "cly" "rkn" "cyp")

###################################################################################################

# Transfer to NAS flag. If not true, transfer to $SITE_LINUX computer instead
# Changes what data is transferred and converted, and where the data flows through
readonly NAS_SITES=("sas" "pgr" "inv" "cly" "rkn" "cyp")

###################################################################################################

# Files each site produces. If a site isn't specified they are not converting/restructuring that 
# type of file
readonly RAWACF_SITES=("sas" "pgr" "inv" "cly" "rkn" "cyp")
readonly BFIQ_SITES=()
readonly ANTENNAS_IQ_SITES=("sas" "pgr" "inv" "cly" "rkn" "cyp")

# Special case sites. If a site is specified here, the data flow will be slightly altered to 
# accomodate the site
readonly LOW_MEMORY_SITES=("pgr" "inv" "cly" "rkn" "sas" "cyp")

###################################################################################################

# Define variables needed for telemetry
readonly TELEMETRY_DIR=""		# TODO: Configure
readonly TELEMETRY="user@hostname"	# TODO: Configure
readonly TELEMETRY_RSH="ssh"

###################################################################################################

# Define which experiment CPIDs are allowed to be distributed
# 151 - Normalscan
# 3503 - Twofsound
# 157 - NormalSound
# 191 - InterleavedScan
readonly DISTRIBUTED_CPIDS=("151" "3503" "157" "191")

###################################################################################################

# Define which CPIDs are widebeam experiments
# 3800 - FullFOV
readonly WIDEBEAM_CPIDS=("3800")
