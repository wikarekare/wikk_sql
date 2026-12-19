#!/bin/bash
#Local checking. Creates pkg/

#Package project name and version, which needs to match the VERSION in the class declaration (as a safety check)
. version

rv run bundle exec rake clobber
rv run bundle exec rake build
# sbin/gendoc.sh #Ensure History file is uptodate, and use yard to generate html docs.
