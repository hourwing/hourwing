#!/bin/sh
# Downloads the Linux x86_64 archive of the newest published release before TAG into DIR, checks
# it against the release's SHA256SUMS and prints the path of its binary. A TAG that is not a
# version, such as a branch name, selects the newest release. Prints nothing when there is no
# such release. Needs gh with GH_TOKEN (and GH_REPO outside a clone).
#
#   tools/previous-release.sh TAG DIR
set -eu
tag="$1"
dir="$2"
# Query published releases first without swallowing gh failures (auth/API/network errors must fail closed).
raw_releases="$(gh release list --exclude-drafts --exclude-pre-releases --limit 100 \
  --json tagName --jq '.[].tagName')"
releases="$(printf '%s\n' "${raw_releases}" | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true)"
case "${tag}" in
  v[0-9]*.[0-9]*.[0-9]*)
    previous="$(printf '%s\n%s\n' "${releases}" "${tag}" | sed '/^$/d' | sort -uV |
      awk -v tag="${tag}" '$0 == tag { print last; exit } { last = $0 }')" ;;
  *)
    previous="$(printf '%s\n' "${releases}" | sed '/^$/d' | sort -V | tail -n 1)" ;;
esac
if [ -z "${previous}" ]; then
  echo "previous-release: confirmed no published release precedes ${tag}" >&2
  exit 0
fi
echo "previous-release: selected ${previous} before ${tag}" >&2
archive="hourwing-${previous}-x86_64-unknown-linux-gnu"
mkdir -p "${dir}"
gh release download "${previous}" --dir "${dir}" --clobber \
  --pattern "${archive}.tar.gz" --pattern SHA256SUMS
(cd "${dir}" && grep " ${archive}.tar.gz\$" SHA256SUMS | sha256sum -c - >&2)
tar -xzf "${dir}/${archive}.tar.gz" -C "${dir}"
echo "${dir}/${archive}/hourwing"
