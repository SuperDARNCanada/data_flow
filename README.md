# SuperDARN Data Flow
This repo contains scripts related to data flow and management, from file generation to
distribution. Each server uses different scripts, but all are contained in this repo. Directories
are separated by server and usage.

- **borealis** - Scripts run on the site Borealis computers (bore206, main207). These scripts
  transfer Borealis rawacf and antennas\_iq data files from the computer to the site NAS (nas203).
- **site-linux** - Scripts run on the site distribution computers (dist204, dist205). These
  computers perform extra data processing and transfer files from the site NAS to campus.
- **campus** - Scripts run on the on-campus data server (sdc-serv). These scripts verify files
  received from site and move them to respective directories for data backup, staging for other
  institutions, and staging for the SuperDARN data mirror.
- **mirror** - Scripts run on the on-campus data server (sdc-serv). These scripts control the USask
  SuperDARN Mirror using Globus scripts, and syncs data with the other SuperDARN mirrors.
- **inotify_daemons** - Files needed to operate the dataflow as a persistent daemon using `systemd`.
  The `.daemon` files use `inotifywait` to monitor the data flow and trigger data flow scripts once
  the preceding data flow process has finished execution. The `.daemon` scripts are designed to be
  run via `systemd`, configured using the corresponding `.service` file.
- **library** - Bash and python functions and tools used by data flow scripts.

## How It Works
The SuperDARN data flow scripts execute in the following order:

1. `borealis/rsync_to_nas`: Move 2-hour blocks of Borealis files (rawacf, antennas\_iq) to the site
storage (default is the site NAS). Triggered via `borealis.daemon` when the next 2-hour Borealis file
is first written to.
2. `site-linux/plot_antennas_iq`: reads in the antennas\_iq files after the previous script has run.
Creates plots of the iq data for each rx path using the last generated file. Triggered via
`site-linux.daemon` once `borealis.daemon` finishes running.
3. `site-linux/rsync_to_campus`: Moves rawacf files and iq plots from the site NAS to the university
campus server at sdc-serv. Triggered via `site-linux.daemon` when `plot_antennas_iq` finishes executing. 
4. `campus/convert_on_campus`: Converts rawacf array files to DMAP files for sites specified in
`config.sh`. Sites that don't need to convert anything just skip to end of script. Triggered via
`campus.daemon` when `site-linux.daemon` finishes running. 
5. `campus/distribute_borealis_data`: Copy DMAP files to respective directories for distribution to
other institutions, the Globus mirror, and CEDAR. Backs up DMAP and array files to the campus NAS.
Triggered via `campus.daemon` when `convert_on_campus` finishes executing.
6. `campus/archive_iq_plots`: Archives any iq plots on campus that are over 24 hours old by moving
them to an archive directory. Triggered via `campus.daemon` when `distribute_borealis_data` finishes
executing. 


Each script is triggered by an inotify daemon unique to each computer. These daemons run on each of 
the data flow computers (borealis, site-linux, and sdc-serv) and run sequentially using 
inotify to trigger each daemon script in order. Hidden directories `.inotify_flags/` and 
`inotify_watchdir/` are created and used to manage inotify flags. The daemon scripts are as follows:

- `borealis.daemon`: Runs on the Borealis computer. Executes `rsync_to_nas` when inotify sees a new
2-hour borealis file get created. When `rsync_to_nas` finishes, the daemon sends a "flag" file to the
site-linux computer to trigger the next data flow daemon
- `site-linux.daemon`: Runs on the Site-Linux computer. Executes `plot_antennas_iq` and `rsync_to_campus`
sequentially as soon as `rsync_to_nas` finishes. Triggered on flag sent by `borealis.daemon`.
- `campus.daemon`: Runs on sdc-serv. Executes `convert_on_campus`, `distribute_borealis_data`, and
`archive_iq_plots` sequentially as soon as `rsync_to_campus` finishes. Triggered by flag sent by
`site-linux.daemon`.

Each of these daemons are configured through `systemd`, as described below. The `.service` files
are provided in `inotify_daemons/`, alongside their corresponding `.daemon` files.

## How To Install

To use this repository, follow the following steps:

1. Clone the data flow repository: `git clone https://github.com/SuperDARNCanada/data_flow.git`
2. Install `inotifywait` via zypper with `sudo zypper in inotify-tools`.
3. Set up an ssh link between the current computer and next computer in dataflow to work without
   password. This is required for the sending of inotify flags between computers.
    - As the user running the dataflow, create a key (if no key already created):
    `ssh-keygen -t ecdsa -b 521`
    - Copy the public key to the destination computer: `ssh-copy-id user@host`
    - Computers that must be linked: Borealis -> Site-Linux, Site-Linux -> sdc-serv
    - For telemetry purposes, each data flow computer must also be linked to a logging user on
      campus, so copy the ssh keys to that user on sdc-serv as well
4. Install the inotify daemon for the respective computer you are installing on. See below for
   detailed instructions.
5. Configure SSH multiplexing if setting up a site-linux computer. See below for more details.
6. Ensure the `pydarnio-env` virtual environment is set up in home directory and configured
   correctly.
    - To link `pydarnio-env` to the current branch in the `~/pyDARNio/` local repo, do the following
    commands:
        - `source ~/pydarnio-env/bin/activate`
        - `pip install -e ~/pyDARNio`
    - If the `-e` is omitted, the `pydarnio-env` will just be installed with the current branch of
    `~/pyDARNio`, and won't be updated if the branch changes.
7. Check the logs to ensure the data flow is working correctly
    - The inotify daemon logs are available in the `~/logs/inotify_daemons/` directory
    - The data flow script logs are available in the `~/logs/[script name]` directory
8. For telemetry purposes, summary logs are available for each script in the `~/logs/[script
name]/summary/` directory. These logs contain the status of all operations on each file and easily
parseable to monitor data flow operation. Each script rsyncs the summary files to the logging user
on sdc-serv for uploading to the Engineering dashboard. SSH password-free connection must be setup
between each computer and logging user on sdc-serv for this to work correctly. 
9. To modify the data flow easily, a `config.sh` file is provided. This file specifies:
    - If the data flow can use the NAS at a site
    - What Borealis filetypes are to be converted and restructured
    - Which sites have bandwidth / memory limitations
    - Where logs should be synched for telemetry


### Setting up the inotify daemon
To set up the inotify daemon for a given data flow computer, complete the following steps. The files
needed are located in `inotify_daemons/`.

- Determine which computer you are configuring, and which files to use:

  | Computer                         | Daemon file          | Service file                  |
  |----------------------------------|----------------------|-------------------------------|
  | Borealis (bore206, main207)      | `borealis.daemon`    | `borealis_dataflow.service`   |
  | Site-Linux (dist204, dist205)    | `site-linux.daemon`  | `site-linux_dataflow.service` |
  | Campus server (sdc-serv)         | `campus.daemon`      | `campus_dataflow@.service`    |

- Copy the daemon file to `/usr/local/bin/`. This is required for computers running SELinux
  (default on OpenSUSE 16.0 or newer), as `systemd` cannot execute scripts located in a home
  directory. For example: `sudo cp inotify_daemons/borealis.daemon /usr/local/bin/`
   - Use `cp`, not `mv`. A moved file keeps its home directory SELinux label and will still be
     blocked. If the service fails with a permission error, reset the label with
     `sudo restorecon -v /usr/local/bin/*.daemon`
- Copy the service file to `/etc/systemd/system/`. Ensure the `ExecStart=` line matches where
  the daemon file is located.
- Enable and start the service: `sudo systemctl enable --now borealis_dataflow.service`
   - For the campus server, specify the radar site as the service instance, e.g.
     `sudo systemctl enable --now campus_dataflow@sas.service`. One service will run for each
     radar site.

To verify that the daemon is running properly, run `systemctl status [service name]` and check the
corresponding log file in `~/logs/inotify_daemons/`. If the service has failed, check the error logs
with `sudo journalctl -xeu [service name]`

#### Updating the daemon
Since the daemon runs from a copy in `/usr/local/bin/`, pulling changes into the `data_flow`
repository does **not** update the running daemon. After pulling changes to a `.daemon` file, copy
it to `/usr/local/bin/` again and restart the service:

```
sudo cp inotify_daemons/[daemon file] /usr/local/bin/
sudo systemctl restart [service name]
```

If a `.service` file changes, copy it to `/etc/systemd/system/` again, then run
`sudo systemctl daemon-reload` before restarting the service.

#### Migrating from the old setup
Older installs placed the service files in `/usr/lib/systemd/system/` with `ExecStart=` pointing
into the home directory. To migrate a computer to the new setup:

```
sudo systemctl disable --now [service name]
sudo rm /usr/lib/systemd/system/[service file]
sudo systemctl daemon-reload
```

Then follow the setup steps above.


### Setting up SSH multiplexing
The University of Saskatchewan has a firewall which blocks an IP address from connecting to the
campus network if 50 connection requests are made within one minute. The `rsync_to_campus` script
can easily hit this mark when sending `antennas_iq` plots, so SSH multiplexing is recommended. To
configure this:

1. log into the remote computer that will be running the `rsync_to_campus` script (i.e. a site-linux
computer).
2. `cd ~/.ssh`
3. `mkdir controlmasters`
4. Edit the file called `config`, adding the following (`[xxx]` indicates to fill in the value
   intelligently):
```
HOST [address of the campus computer, either hostname or IP]
    User [username]
    ControlPath ~/.ssh/controlmasters/%C
    ControlMaster auto
    ControlPersist 10m
```
5. Verify that the settings are working by running `ssh -N -f [username]@[address]; ssh -O check [username]@[address]`,
   where username and address are the same as those set in the config file. The output will be something like:
```
Success:
site_user@site:~> ssh -N -f [username]@[address]; ssh -O check [username]@[address]
Master running (pid=15739)

Failure:
site_user@site:~> ssh -N -f [username]@[address]; ssh -O check [username]@[address]
Control socket connect(/home/[site_user]/.ssh/controlmasters/3354587955ba492d0d5f595f8619d902ac0192a7): No such file or directory
```


