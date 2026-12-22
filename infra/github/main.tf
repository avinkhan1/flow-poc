terraform {
  required_version = "1.17.3"

  required_providers {
    github = {
      source  = "integrations/github"
      version = "6.13.0"
    }
  }
}

provider "github" {
  owner = "avinkhan1"
}

resource "github_repository_ruleset" "protect_main" {
  name        = "protect-main"
  repository  = "flow-poc"
  target      = "branch"
  enforcement = "active"

  conditions {
    ref_name {
      include = ["~DEFAULT_BRANCH"]
      exclude = []
    }
  }

  rules {
    deletion         = true
    non_fast_forward = true

    pull_request {
      required_approving_review_count = 0
    }

    required_status_checks {
      required_check {
        context        = "check"
        integration_id = 15368
      }
    }
  }
}
