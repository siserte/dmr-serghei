#!/bin/bash

jobid=$(echo $2 | cut -d " " -f2 | cut -d "=" -f2)
event=$(echo $2 | cut -d " " -f8)

case $event in
COMPLETED,)
    filename="/home/bsc21/bsc21334/MAIL-SERGIO-TEST-$event-$jobid"
    touch $filename
    ;; 
esac
