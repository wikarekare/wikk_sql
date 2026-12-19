#!/bin/bash
. version

rm -rf doc/*
#we build the git docs in docs, and then copy it over the github local version
rv run bundle exec yard doc
cp -r doc/* gitdoc
#clean up the docs/ dir for next time

#( cd gitdoc; git add . ; git commit -a --allow-empty-message -m ""; git push origin gh-pages )
